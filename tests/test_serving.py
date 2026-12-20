"""Fallos en serving (C12): reintentos, destino ausente, conexión caída y consultas sin trabajo en el cliente.
Ninguna prueba necesita AstraDB ni red: se usa una sesión falsa que imita a cassandra-driver."""
from collections import namedtuple
from datetime import date

import pytest
from cassandra.cluster import NoHostAvailable

from cpa import lake, serving
from cpa.pipeline import run_pipeline
from cpa.run_log import RunLog


class FakeSession:
    """Imita prepare/execute de cassandra-driver: guarda lo que se ejecutó y devuelve filas fijas."""
    def __init__(self, rows=()):
        self.rows, self.calls = list(rows), []

    def prepare(self, cql):
        return cql

    def execute(self, stmt, params=None):
        self.calls.append((stmt, params))
        return list(self.rows)


def test_reintenta_y_anda_al_tercer_intento():
    calls, sleeps, log = [], [], []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise NoHostAvailable("sin hosts", {})
        return "conectado"

    out = serving.with_retries(flaky, attempts=3, backoff_s=2, retry_on=(NoHostAvailable,), sleep=sleeps.append, log=log)
    assert out == "conectado" and len(calls) == 3
    assert sleeps == [2, 4]                                  # espera creciente
    assert [a["attempt"] for a in log] == [1, 2]


def test_falla_siempre_se_propaga_despues_del_ultimo_intento():
    log = []
    with pytest.raises(NoHostAvailable):
        serving.with_retries(lambda: (_ for _ in ()).throw(NoHostAvailable("caída", {})), attempts=3, backoff_s=0,
                             retry_on=(NoHostAvailable,), sleep=lambda s: None, log=log)
    assert len(log) == 3


def test_un_error_que_no_es_de_red_no_se_reintenta():
    calls = []

    def bad():
        calls.append(1)
        raise ValueError("CQL inválido")

    with pytest.raises(ValueError):
        serving.with_retries(bad, attempts=3, backoff_s=0, retry_on=(NoHostAvailable,), sleep=lambda s: None)
    assert len(calls) == 1


def test_sin_destino_el_serving_queda_salteado_en_el_run_log(spark, tmp_cfg, monkeypatch):
    monkeypatch.setattr("cpa.pipeline.serving_target", lambda: None)
    cfg = tmp_cfg()
    log = RunLog(cfg)
    out = run_pipeline(spark, cfg, log, stages=("serving",), serving_params={"org_id": "x"})
    assert out["serving"]["status"] == "skipped" and "AstraDB" in out["serving"]["reason"]
    assert [r["status"] for r in log.rows] == ["skipped"]


def test_conexion_caida_registra_error_y_no_toca_gold(spark, tmp_cfg, monkeypatch):
    cfg = tmp_cfg(serving={"retry_backoff_s": 0, "connect_retries": 3})
    gold = lake.zone_path(cfg, "gold", "org_daily_usage_by_service")
    lake.write_parquet(cfg, spark.createDataFrame([("a", 1.0)], "org_id STRING, daily_cost_usd DOUBLE"), gold, num_files=1)
    before = lake.path_stats(gold)

    def down(cfg_, target):
        raise NoHostAvailable("AstraDB hibernada", {})
    monkeypatch.setattr(serving, "serving_target", lambda: "astra")
    monkeypatch.setattr(serving, "_connect", down)

    log = RunLog(cfg)
    with pytest.raises(NoHostAvailable):
        serving.run_serving(spark, cfg, log, params={})
    row = log.rows[-1]
    assert row["status"] == "error" and "NoHostAvailable" in row["error"]
    assert len(row["connect_failed_attempts"]) == 3
    assert lake.path_stats(gold) == before and spark.read.parquet(gold).count() == 1


def test_p2_lee_el_ranking_con_limit_y_no_reordena():
    Row = namedtuple("Row", "rank service cost_usd_14d days_with_usage window_start window_end")
    rows = [Row(1, "compute", 90.0, 14, date(2025, 8, 18), date(2025, 8, 31)),
            Row(2, "storage", 95.0, 14, date(2025, 8, 18), date(2025, 8, 31))]   # orden de Cassandra, a propósito "mal"
    s = FakeSession(rows)
    out = serving.query_p2(s, "org_a", date(2025, 8, 31), 2)
    cql, params = s.calls[0]
    assert "FROM top_services_by_org_14d" in cql and "LIMIT ?" in cql and "ORDER BY" not in cql
    assert params == ("org_a", date(2025, 8, 31), 2)
    assert [r["service"] for r in out] == ["compute", "storage"]     # el cliente no reordena
    assert out[0]["window_start"] == "2025-08-18"                     # fechas en texto ISO


def test_consultas_leen_una_sola_particion_sin_allow_filtering():
    for name, cql in serving.CQL.items():
        assert "ALLOW FILTERING" not in cql and "GROUP BY" not in cql and "WHERE" in cql, name
    s = FakeSession()
    serving.query_p3(s, "critical", date(2025, 8, 31))
    assert s.calls[0][1] == ("critical", date(2025, 8, 2), date(2025, 8, 31))   # 30 días incluidos


def test_archivos_cql_se_separan_y_sin_comentarios():
    from cpa.config import REPO_ROOT
    stmts = serving.split_cql((REPO_ROOT / "cql" / "01_schema.cql").read_text(encoding="utf-8"))
    assert len(stmts) == len(serving.SERVING_TABLES)
    assert all(s.startswith("CREATE TABLE IF NOT EXISTS cpa.") and "--" not in s for s in stmts)
    names = {s.split("cpa.", 1)[1].split()[0] for s in stmts}
    assert names == set(serving.SERVING_TABLES)


def test_parametros_por_defecto_ventanas_contra_as_of(cfg):
    p = serving.default_params(cfg, "org_a", ("2025-08-01", "2025-08-14"))
    assert p["as_of"] == date(2025, 8, 31) and p["p1_range"] == (date(2025, 8, 1), date(2025, 8, 14))
    assert p["p4_months"] == (date(2025, 6, 1), date(2025, 8, 1))          # tres meses, inclusive
    assert p["p5_range"] == (date(2025, 8, 18), date(2025, 8, 31))         # 14 días, inclusive
    assert (p["severity"], p["top_n"]) == ("critical", 3)
