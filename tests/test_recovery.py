"""Recuperación (C13): stream que se corta y se reanuda, micro-lote reintentado, reinicio del lago y retención.
Cada prueba usa un lago temporal; Landing es una copia del lote de prueba (tests/fixtures)."""
import shutil
from datetime import date, datetime

import pytest
from pyspark.sql import functions as F

from cpa import bronze_stream, lake
from cpa.bronze_stream import make_batch_writer, run_bronze_stream
from cpa.run_log import RunLog
from cpa.schemas import USAGE_EVENTS

FIXTURE_EVENTS = lake.Path(__file__).resolve().parent / "fixtures" / "landing" / "usage_events_stream"


def landing_with(tmp_path, *files):
    """Landing temporal con los archivos de eventos indicados del lote de prueba."""
    d = tmp_path / "landing" / "usage_events_stream"
    d.mkdir(parents=True, exist_ok=True)
    for f in files:
        shutil.copy(FIXTURE_EVENTS / f, d / f)
    return tmp_path / "landing"


def bronze_events(spark, cfg):
    return spark.read.parquet(lake.zone_path(cfg, "bronze", "usage_events"))


def test_stream_cortado_a_mitad_se_reanuda_sin_duplicar_ni_perder(spark, tmp_cfg, tmp_path, monkeypatch):
    """Un archivo por micro-lote. El segundo micro-lote falla antes de escribir (se corta el proceso): el primero
    quedó confirmado en el checkpoint. Al relanzar, Spark rehace el micro-lote pendiente con los mismos archivos."""
    landing = landing_with(tmp_path, "events_fx_0001.jsonl", "events_fx_0002.jsonl")
    cfg = tmp_cfg(landing=landing, streaming={"max_files_per_trigger": 1})
    real = make_batch_writer

    def failing(cfg_, stats):
        write = real(cfg_, stats)

        def write_batch(df, batch_id):
            if batch_id == 1:
                raise RuntimeError("se cortó el proceso")
            write(df, batch_id)
        return write_batch

    monkeypatch.setattr(bronze_stream, "make_batch_writer", failing)
    log = RunLog(cfg)
    with pytest.raises(Exception):
        run_bronze_stream(spark, cfg, log)
    assert log.rows[-1]["status"] == "error"
    assert bronze_events(spark, cfg).count() == 11            # primer archivo: 12 líneas, 1 ilegible

    monkeypatch.setattr(bronze_stream, "make_batch_writer", real)
    st = run_bronze_stream(spark, cfg, log)
    assert st["rows_read"] == 2 and st["rows_duplicated"] == 1   # fx_ok_1 repetido: lo descarta el estado del dedupe
    df = bronze_events(spark, cfg)
    assert df.count() == 12 == df.select("dedupe_key").distinct().count()


def test_archivo_nuevo_despues_de_terminar_se_procesa_una_vez(spark, tmp_cfg, tmp_path):
    landing = landing_with(tmp_path, "events_fx_0001.jsonl")
    cfg = tmp_cfg(landing=landing)
    log = RunLog(cfg)
    assert run_bronze_stream(spark, cfg, log)["rows_read"] == 12
    landing_with(tmp_path, "events_fx_0002.jsonl")              # llega un archivo nuevo
    assert run_bronze_stream(spark, cfg, log)["rows_read"] == 2
    assert run_bronze_stream(spark, cfg, log)["rows_read"] == 0   # nada pendiente
    assert bronze_events(spark, cfg).count() == 12


def test_microlote_reintentado_reemplaza_su_carpeta(spark, tmp_cfg):
    cfg = tmp_cfg()
    schema = USAGE_EVENTS.add("source_file", "string").add("ingest_ts", "timestamp").add("dedupe_key", "string")
    rows = [tuple([f"e{i}", datetime(2025, 8, 1), "org_fx1", "res_fx1", "compute", "sa-east", "requests", "1",
                   "count", 1.0, 2, 0.1, None, None, "f.jsonl", datetime(2025, 9, 1), f"e{i}"]) for i in range(3)]
    batch = spark.createDataFrame(rows, schema)
    stats = []
    write = make_batch_writer(cfg, stats)
    write(batch, 7)
    write(batch, 7)                                              # Spark reintenta el mismo micro-lote
    folder = lake.zone_path(cfg, "bronze", "usage_events", "ingest_date=2025-09-01", "batch_id=7")
    assert lake.path_stats(folder)["files"] == 1 and spark.read.parquet(folder).count() == 3


def test_reinicio_del_lago_y_reproceso_dan_lo_mismo(spark, tmp_cfg, tmp_path):
    landing = landing_with(tmp_path, "events_fx_0001.jsonl", "events_fx_0002.jsonl")
    cfg = tmp_cfg(landing=landing)
    log = RunLog(cfg)
    run_bronze_stream(spark, cfg, log)
    first = sorted(r[0] for r in bronze_events(spark, cfg).select("dedupe_key").collect())

    removed = lake.reset_lake(cfg)
    assert any(p.endswith("checkpoints") for p in removed) and any(p.endswith("bronze") for p in removed)
    assert not lake.Path(cfg.paths["checkpoints"]).exists()      # Bronze de eventos y checkpoint se borran juntos
    assert (landing / "usage_events_stream" / "events_fx_0001.jsonl").exists()   # Landing intacto

    st = run_bronze_stream(spark, cfg, log)
    assert st["rows_read"] == 14
    assert sorted(r[0] for r in bronze_events(spark, cfg).select("dedupe_key").collect()) == first


def test_retencion_borra_solo_lo_vencido(tmp_cfg):
    cfg = tmp_cfg()
    bronze, quarantine = lake.Path(cfg.paths["bronze"]), lake.Path(cfg.paths["quarantine"])
    for rel in ("customers_orgs/ingest_date=2025-01-01", "customers_orgs/ingest_date=2025-02-01",   # snapshots viejos
                "users/ingest_date=2025-01-01",                                                      # único snapshot
                "billing_monthly/ingest_date=2024-01-01", "billing_monthly/ingest_date=2025-06-01",
                "usage_events/ingest_date=2024-01-01/batch_id=0"):
        (bronze / rel).mkdir(parents=True)
    for rel in ("usage_events/ingest_date=2025-07-01", "usage_events/ingest_date=2025-08-25"):
        (quarantine / rel).mkdir(parents=True)

    today = date(2025, 9, 1)
    plan = lake.apply_retention(cfg, today=today, dry_run=True)
    vencidas = sorted(f"{p['zona']}/{p['tabla']}/{p['particion']}" for p in plan)
    assert vencidas == ["bronze/billing_monthly/ingest_date=2024-01-01", "bronze/customers_orgs/ingest_date=2025-01-01",
                        "bronze/usage_events/ingest_date=2024-01-01", "quarantine/usage_events/ingest_date=2025-07-01"]
    assert (bronze / "billing_monthly" / "ingest_date=2024-01-01").exists()        # dry-run no borra

    lake.apply_retention(cfg, today=today, dry_run=False)
    assert not (bronze / "billing_monthly" / "ingest_date=2024-01-01").exists()
    assert (bronze / "customers_orgs" / "ingest_date=2025-02-01").exists()          # el último snapshot queda
    assert (bronze / "users" / "ingest_date=2025-01-01").exists()
