"""Silver batch: reglas R4 y R8 a R15 (quality_batch.py) y el lote de prueba de punta a punta (D23)."""
from datetime import date

import pytest

from cpa import lake
from cpa.bronze_batch import run_bronze_batch
from cpa.run_log import RunLog
from cpa.silver import build_dim_org, conform_dim_org
from cpa.silver_batch import conform_billing, conform_tickets, conform_users, keep_latest, run_silver_batch

BILLING_DDL = ("invoice_id STRING, org_id STRING, month DATE, subtotal DOUBLE, credits DOUBLE, taxes DOUBLE, "
               "currency STRING, exchange_rate_to_usd DOUBLE")
TICKETS_DDL = ("ticket_id STRING, org_id STRING, category STRING, severity STRING, created_at DATE, "
               "resolved_at DATE, csat DOUBLE, sla_breached BOOLEAN")


@pytest.fixture
def dim_org(spark):
    return spark.createDataFrame([("org_a", date(2025, 2, 1))], "org_id STRING, signup_date DATE")


def by_key(df, key, *cols):
    return {r[key]: tuple(r[c] for c in cols) for r in df.collect()}


def test_billing_usd_nota_de_credito_y_moneda_desconocida(spark, dim_org):
    m = date(2025, 7, 1)
    rows = [("usd", "org_a", m, 100.0, None, 21.0, "usd", 0.98),     # USD con tasa != 1 -> 1 y fx_suspect (R9)
            ("cn", "org_a", m, -50.0, 60.0, 10.5, "ARS", 0.002),     # nota de crédito (R11) y créditos > subtotal (R12)
            ("brl", "org_a", m, 100.0, None, 21.0, "BRL", 0.2),      # moneda desconocida (R8)
            ("sin_tasa", "org_a", m, 100.0, None, 21.0, "EUR", None),  # tasa inválida (R8)
            ("huerfana", "org_x", m, 100.0, None, 21.0, "USD", 1.0)]   # organización inexistente (R4)
    out = by_key(conform_billing(spark.createDataFrame(rows, BILLING_DDL), dim_org), "invoice_id",
                 "fx_rate_applied", "fx_suspect", "credits", "taxes", "revenue_usd", "is_credit_note",
                 "credits_exceed_subtotal", "dq_errors")
    assert out["usd"][:5] == (1.0, True, 0.0, 21.0, 121.0) and out["usd"][7] == []
    assert out["cn"][3] == -10.5 and out["cn"][5] and out["cn"][6]
    assert out["cn"][4] == pytest.approx((-50 - 60 - 10.5) * 0.002)          # la nota de crédito resta completa
    assert out["brl"][7] == ["R8_unknown_currency"]
    assert out["sin_tasa"][7] == ["R8_invalid_exchange_rate"]
    assert out["huerfana"][7] == ["R4_orphan_org_id"]


def test_tickets_csat_abierto_fuera_de_rango_y_anterior_al_alta(spark, dim_org):
    d = date(2025, 8, 1)
    rows = [("ok", "org_a", "billing", " Critical ", d, date(2025, 8, 2), 4.0, False),
            ("abierto", "org_a", "billing", "high", d, None, 5.0, False),      # R14
            ("csat7", "org_a", "billing", "low", d, d, 7.0, False),            # R10
            ("viejo", "org_a", "billing", "low", date(2025, 1, 5), d, 3.0, False),  # R13
            ("sin_sev", "org_a", "billing", "  ", d, d, 3.0, False),           # R1: severidad vacía
            ("sin_fecha", "org_a", "billing", "low", None, d, 3.0, False)]     # R1: sin fecha
    out = by_key(conform_tickets(spark.createDataFrame(rows, TICKETS_DDL), dim_org), "ticket_id",
                 "severity", "is_open", "csat", "csat_on_open_ticket", "csat_out_of_range", "is_before_org_signup",
                 "dq_errors")
    assert out["ok"] == ("critical", False, 4.0, False, False, False, [])      # severidad normalizada
    assert out["abierto"][1] and out["abierto"][3]
    assert out["csat7"][2] is None and out["csat7"][4]
    assert out["viejo"][5]
    assert out["sin_sev"][6] == ["R1_missing_key"] and out["sin_fecha"][6] == ["R1_missing_key"]


def test_users_sin_email_y_login_anterior_al_alta(spark, dim_org):
    df = spark.createDataFrame(
        [("u1", "org_a", " Ana@Example.com ", "Admin", True, date(2025, 2, 1), date(2025, 1, 1))],
        "user_id STRING, org_id STRING, email STRING, role STRING, active BOOLEAN, created_at DATE, last_login DATE")
    out = conform_users(df, dim_org)
    assert "email" not in out.columns
    r = out.first()
    import hashlib
    assert r["email_hash"] == hashlib.sha256(b"ana@example.com").hexdigest() and r["email_domain"] == "example.com"
    assert r["role"] == "admin" and r["is_login_before_created"]


def test_dim_org_nps_fuera_de_rango_y_enterprise_desde_plan_tier(spark):
    df = spark.createDataFrame([("a", "Enterprise ", False, 101.0), ("b", "free", True, 50.0), ("c", "pro", False, None)],
                               "org_id STRING, plan_tier STRING, is_enterprise BOOLEAN, nps_score DOUBLE")
    df = df.withColumn("hq_region", df.org_id)
    out = by_key(conform_dim_org(df), "org_id", "plan_tier", "is_enterprise", "enterprise_flag_mismatch",
                 "nps_score", "nps_out_of_range")
    assert out["a"] == ("enterprise", True, True, None, True)
    assert out["b"] == ("free", False, True, 50.0, False)
    assert out["c"] == ("pro", False, False, None, False)


def test_incremental_gana_la_ultima_version(spark):
    from datetime import datetime
    df = spark.createDataFrame([("t1", "abierto", datetime(2025, 9, 1), "a.csv"),
                                ("t1", "resuelto", datetime(2025, 9, 2), "a.csv"),
                                ("t2", "abierto", datetime(2025, 9, 1), "a.csv")],
                               "ticket_id STRING, estado STRING, ingest_ts TIMESTAMP, source_file STRING")
    latest, superseded = keep_latest(df, ["ticket_id"])
    assert by_key(latest, "ticket_id", "estado") == {"t1": ("resuelto",), "t2": ("abierto",)}
    assert superseded.count() == 1


def test_lote_de_prueba_silver_batch(spark, tmp_cfg):
    """El lote de tests/fixtures/ (ver su README): conservación y un caso por regla."""
    cfg = tmp_cfg()
    log = RunLog(cfg)
    run_bronze_batch(spark, cfg, log, sources=["customers_orgs", "resources", "billing_monthly",
                                               "support_tickets", "users"])
    # Los eventos no hacen falta: Silver batch solo necesita dim_org.
    lake.write_parquet(cfg, build_dim_org(spark, cfg), lake.zone_path(cfg, "silver", "dim_org"), num_files=1)
    res = run_silver_batch(spark, cfg, log, tables=["billing", "tickets", "dim_user"])

    b, t, u = res["billing"], res["tickets"], res["dim_user"]
    assert (b["rows_read"], b["rows_written"], b["rows_rejected"], b["conserva"]) == (6, 3, 3, True)
    assert b["errors"] == {"R4_orphan_org_id": 1, "R8_unknown_currency": 1, "R8_invalid_exchange_rate": 1}
    assert b["flags"] == {"fx_suspect": 1, "credits_imputed": 1, "is_credit_note": 1, "credits_exceed_subtotal": 1}
    assert (t["rows_written"], t["rows_rejected"], t["conserva"]) == (5, 1, True)
    assert t["flags"] == {"is_open": 1, "csat_out_of_range": 1, "is_before_org_signup": 1, "csat_on_open_ticket": 1}
    assert (u["rows_written"], u["rows_rejected"], u["flags"]["is_login_before_created"]) == (2, 1, 1)

    dim = spark.read.parquet(lake.zone_path(cfg, "silver", "dim_org"))
    fx4 = dim.where("org_id = 'org_fx4'").first()
    assert fx4["nps_out_of_range"] and fx4["enterprise_flag_mismatch"] and not fx4["is_enterprise"]
    q = spark.read.parquet(lake.zone_path(cfg, "quarantine", "silver_dim_user"))
    assert "email" not in q.columns                                         # ni en quarantine se guarda el email
