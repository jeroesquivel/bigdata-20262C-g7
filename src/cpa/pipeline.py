"""Orquestación del pipeline (D10): las etapas en orden, con una fila de run_log por etapa.

Si una etapa falla, queda registrada con status "error" y el error se propaga: las etapas siguientes
dependen de la anterior, así que no tiene sentido seguir. Si no hay destino de serving (sin credenciales de
AstraDB ni Cassandra local), la etapa queda registrada como "skipped" con el motivo.
"""
from pyspark.sql import functions as F

from cpa import lake
from cpa.anomalies import run_anomalies
from cpa.bronze_batch import run_bronze_batch
from cpa.bronze_stream import run_bronze_stream
from cpa.config import serving_target
from cpa.gold import run_gold, run_gold_marts
from cpa.schemas import CSV_SOURCES
from cpa.silver import run_silver
from cpa.silver_batch import TABLES as SILVER_BATCH_TABLES
from cpa.silver_batch import run_silver_batch

STAGES = ("bronze_batch", "bronze_stream", "silver", "silver_batch", "gold", "gold_marts", "anomalies", "serving")

GOLD_TABLES = ("org_daily_usage_by_service", "top_services_by_org_14d", "tickets_by_org_date",
               "tickets_by_severity_date", "revenue_by_org_month", "genai_tokens_by_org_date", "cost_anomaly_mart")


def run_pipeline(spark, cfg, run_log, stages=STAGES, serving_params=None):
    """Corre las etapas pedidas. serving_params sale de serving.default_params; sin él no se publica."""
    results = {}
    if "bronze_batch" in stages:
        results["bronze_batch"] = run_bronze_batch(spark, cfg, run_log)
    if "bronze_stream" in stages:
        results["bronze_stream"] = run_bronze_stream(spark, cfg, run_log)
    if "silver" in stages:
        results["silver"] = run_silver(spark, cfg, run_log)
    if "silver_batch" in stages:
        results["silver_batch"] = run_silver_batch(spark, cfg, run_log)
    if "gold" in stages:
        results["gold"] = run_gold(spark, cfg, run_log)
    if "gold_marts" in stages:
        results["gold_marts"] = run_gold_marts(spark, cfg, run_log)
    if "anomalies" in stages:
        results["anomalies"] = run_anomalies(spark, cfg, run_log)
    if "serving" in stages:
        if serving_params is None or serving_target() is None:
            reason = ("sin parámetros de consulta" if serving_params is None
                      else "sin credenciales de AstraDB ni CPA_CASSANDRA_HOST")
            results["serving"] = run_log.skip("serving.cassandra", reason)
        else:
            from cpa.serving import run_serving
            results["serving"] = run_serving(spark, cfg, run_log, serving_params)
    return results


def _table(spark, cfg, zone, *parts):
    path = lake.zone_path(cfg, zone, *parts)
    stats = lake.path_stats(path)
    rows = spark.read.parquet(path).count() if stats["files"] else 0
    return {"tabla": f"{zone}/{'/'.join(parts)}", "filas": rows, "archivos": stats["files"]}


def zone_snapshot(spark, cfg, with_serving=False):
    """Filas y archivos de cada tabla del lago (y de cada tabla de Cassandra), para comparar dos corridas."""
    out = [_table(spark, cfg, "bronze", name) for name in CSV_SOURCES]
    out.append(_table(spark, cfg, "bronze", "usage_events"))
    out += [_table(spark, cfg, "silver", t) for t in ("dim_org", "dim_resource", "usage_events", *SILVER_BATCH_TABLES)]
    out += [_table(spark, cfg, "quarantine", f"silver_{t}") for t in ("usage_events", *SILVER_BATCH_TABLES)]
    out += [_table(spark, cfg, "gold", t) for t in GOLD_TABLES]
    # Sumas de control: si cambiara algún valor (no solo la cantidad de filas), se vería acá.
    checks = (("org_daily_usage_by_service", "daily_cost_usd"), ("revenue_by_org_month", "revenue_usd"),
              ("top_services_by_org_14d", "cost_usd_14d"), ("tickets_by_severity_date", "sla_breached"))
    for table, col in checks:
        df = spark.read.parquet(lake.zone_path(cfg, "gold", table))
        out.append({"tabla": f"gold/{table} (suma {col})", "filas": round(df.agg(F.sum(col)).first()[0], 4),
                    "archivos": None})
    if with_serving:
        from cpa.serving import SERVING_TABLES, read_table
        out += [{"tabla": f"cassandra/cpa.{t}", "filas": read_table(spark, cfg, t).count(), "archivos": None}
                for t in SERVING_TABLES]
    return out


def compare_snapshots(before, after):
    rows = []
    for b, a in zip(before, after):
        rows.append({"tabla": b["tabla"], "filas_antes": b["filas"], "filas_despues": a["filas"],
                     "archivos_antes": b["archivos"], "archivos_despues": a["archivos"],
                     "sin_cambios": b["filas"] == a["filas"] and b["archivos"] == a["archivos"]})
    return rows
