"""Silver de las fuentes batch: facturación, tickets, usuarios, NPS y marketing (sección 7.2 del diseño).

Cada tabla sigue los mismos pasos que usage_events:
  extract   lee Bronze. Las fuentes incrementales (billing, tickets, NPS, marketing) unen todas las particiones
            y se quedan con la versión más reciente de cada clave (D6): un ticket que se resuelve llega de nuevo
            y gana su última versión. Los snapshots (users) toman el último ingest_date.
  transform normaliza texto y fechas y aplica las reglas de quality_batch.py
  validate  separa lo que falla una regla bloqueante (quarantine con dq_errors)
  load      escribe silver/<tabla> y quarantine/silver_<tabla>, un archivo por tabla
Conservación (CE1): filas de Bronze = Silver + quarantine + versiones reemplazadas.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from cpa import lake
from cpa import quality_batch as qb
from cpa.quality import with_dq_errors


def keep_latest(df, key):
    """(última versión de cada clave, versiones reemplazadas). Gana la ingesta más reciente; a igual ingesta,
    el archivo de nombre mayor, para que el resultado no dependa del orden de lectura."""
    w = Window.partitionBy(*key).orderBy(F.col("ingest_ts").desc(), F.col("source_file").desc())
    ranked = df.withColumn("_rn", F.row_number().over(w))
    return ranked.where("_rn = 1").drop("_rn"), ranked.where("_rn > 1").drop("_rn")


def last_snapshot(df):
    """Filas del último ingest_date (snapshots completos, D6)."""
    last = df.agg(F.max("ingest_date")).first()[0]
    return df.where(F.col("ingest_date") == last)


# ---------------------------------------------------------------- transformaciones (sin E/S, se prueban aparte)

def conform_billing(df, dim_org):
    """R4, R8 (bloqueantes), R9, credits nulo a 0, R11 y R12. Agrega los montos en USD de cada factura."""
    df = qb.r4_org_exists(df, dim_org)
    df = qb.r8_currency_valid(df)
    df = qb.r9_usd_rate(df)
    df = qb.credits_default(df)
    df = qb.r11_credit_note(df)
    df = qb.r12_credits_exceed_subtotal(df)
    fx = F.col("fx_rate_applied")
    df = (df.withColumn("month", F.trunc("month", "month"))           # primer día del mes (sección 6.2)
            .withColumn("subtotal_usd", F.round(F.col("subtotal") * fx, 6))
            .withColumn("credits_usd", F.round(F.col("credits") * fx, 6))
            .withColumn("taxes_usd", F.round(F.col("taxes") * fx, 6))
            .withColumn("revenue_usd", F.round((F.col("subtotal") - F.col("credits") + F.col("taxes")) * fx, 6)))
    return with_dq_errors(df, qb.BLOCKING)


def conform_tickets(df, dim_org):
    """R1 y R4 (bloqueantes), R14 (CSAT en ticket abierto), R10 (CSAT fuera de 1 a 5) y R13 (ticket anterior
    al alta). La severidad y la fecha son clave de los marts de tickets y de sus tablas en Cassandra (R1)."""
    severity = qb.norm_lower("severity")
    df = (df.withColumn("severity", F.when(severity != "", severity))   # vacía = sin severidad (R1)
            .withColumn("category", qb.norm_lower("category"))
            .withColumn("ticket_date", F.col("created_at")))
    df = qb.r1_required(df, "severity", "ticket_date")
    df = qb.r4_org_exists(df, dim_org)
    # R14 antes que R10: el flag dice si la fuente trajo un CSAT en un ticket abierto, aunque esté fuera de rango.
    df = qb.r14_csat_on_open(df)
    df = qb.r10_range(df, "csat", 1.0, 5.0, "csat_out_of_range")
    df = qb.r13_ticket_before_signup(df, dim_org)
    df = df.withColumn("resolution_days", F.datediff("resolved_at", "created_at"))
    return with_dq_errors(df, qb.BLOCKING)


def conform_users(df, dim_org):
    """El email es un dato personal: se reemplaza por su hash SHA-256 (en minúsculas y sin espacios), que sirve
    para unir sin exponerlo, y la columna original no pasa a Silver. R4 y R13."""
    df = (df.withColumn("email_hash", F.sha2(F.lower(F.trim("email")), 256))
            .withColumn("email_domain", F.substring_index(F.lower(F.trim("email")), "@", -1))
            .withColumn("role", qb.norm_lower("role"))
            .drop("email"))
    df = qb.r4_org_exists(df, dim_org)
    df = qb.r13_login_before_created(df)
    return with_dq_errors(df, qb.BLOCKING)


def conform_nps(df, dim_org):
    df = qb.r4_org_exists(df, dim_org)
    df = qb.r10_range(df, "nps_score", -100.0, 100.0, "nps_out_of_range")
    return with_dq_errors(df, qb.BLOCKING)


def conform_marketing(df, dim_org):
    df = (df.withColumn("touch_date", F.col("timestamp"))
            .withColumn("channel", qb.norm_lower("channel"))
            .withColumn("campaign", qb.norm_lower("campaign")))
    df = qb.r4_org_exists(df, dim_org)
    return with_dq_errors(df, qb.BLOCKING)


# ---------------------------------------------------------------- tablas

LINEAGE = ["source_file", "ingest_ts", "ingest_date"]

# nombre en Silver -> (fuente en Bronze, clave natural, incremental?, transformación, columnas de salida, flags)
TABLES = {
    "billing": ("billing_monthly", ["invoice_id"], True, conform_billing,
                ["invoice_id", "org_id", "month", "currency", "subtotal", "credits", "taxes", "exchange_rate_to_usd",
                 "fx_rate_applied", "subtotal_usd", "credits_usd", "taxes_usd", "revenue_usd",
                 "fx_suspect", "credits_imputed", "is_credit_note", "credits_exceed_subtotal", *LINEAGE],
                ["fx_suspect", "credits_imputed", "is_credit_note", "credits_exceed_subtotal"]),
    "tickets": ("support_tickets", ["ticket_id"], True, conform_tickets,
                ["ticket_id", "org_id", "ticket_date", "category", "severity", "created_at", "resolved_at",
                 "resolution_days", "is_open", "csat", "sla_breached",
                 "csat_out_of_range", "is_before_org_signup", "csat_on_open_ticket", *LINEAGE],
                ["is_open", "csat_out_of_range", "is_before_org_signup", "csat_on_open_ticket"]),
    "dim_user": ("users", ["user_id"], False, conform_users,
                 ["user_id", "org_id", "email_hash", "email_domain", "role", "active", "created_at", "last_login",
                  "is_login_before_created", *LINEAGE],
                 ["is_login_before_created"]),
    "nps": ("nps_surveys", ["org_id", "survey_date"], True, conform_nps,
            ["org_id", "survey_date", "nps_score", "comment", "nps_out_of_range", *LINEAGE],
            ["nps_out_of_range"]),
    "marketing_touches": ("marketing_touches", ["touch_id"], True, conform_marketing,
                          ["touch_id", "org_id", "touch_date", "campaign", "channel", "clicked", "converted", *LINEAGE],
                          []),
}


def process_table(spark, cfg, run_log, name, dim_org):
    source, key, incremental, conform, columns, flags = TABLES[name]
    with run_log.stage(f"silver_batch.{name}") as st:
        bronze = spark.read.parquet(lake.zone_path(cfg, "bronze", source))
        if incremental:
            current, superseded = keep_latest(bronze, key)
        else:
            current, superseded = keep_latest(last_snapshot(bronze), key)
        checked = conform(current, dim_org).cache()
        valid = checked.where(F.size("dq_errors") == 0)
        rejected = checked.where(F.size("dq_errors") > 0)

        lake.write_parquet(cfg, valid.select(*columns), lake.zone_path(cfg, "silver", name),
                           num_files=1, replace_all=True)
        # Quarantine guarda el registro ya conformado (el original sigue en Bronze) con dq_errors. En users se excluye el email.
        q_cols = [c for c in bronze.columns if c != "email" and c in checked.columns] + ["dq_errors"]
        lake.write_parquet(cfg, rejected.select(*q_cols), lake.zone_path(cfg, "quarantine", f"silver_{name}"),
                           num_files=1, replace_all=True)

        n_read = bronze.count() if incremental else last_snapshot(bronze).count()
        n_silver = spark.read.parquet(lake.zone_path(cfg, "silver", name)).count()
        n_rejected = rejected.count()
        n_superseded = superseded.count()
        errors = {code: checked.where(F.array_contains("dq_errors", code)).count() for code in qb.BLOCKING.values()}
        st.update({"rows_read": n_read, "rows_written": n_silver, "rows_rejected": n_rejected,
                   "rows_duplicated": n_superseded, "conserva": n_read == n_silver + n_rejected + n_superseded,
                   "flags": qb.flag_counts(valid, flags), "errors": {k: v for k, v in errors.items() if v}})
        checked.unpersist()
    return st


def run_silver_batch(spark, cfg, run_log, tables=None):
    """Construye las tablas de Silver batch. Requiere silver/dim_org (etapa silver.dims)."""
    dim_org = spark.read.parquet(lake.zone_path(cfg, "silver", "dim_org"))
    return {name: process_table(spark, cfg, run_log, name, dim_org) for name in (tables or TABLES)}


def quality_rows(results):
    """Una fila por tabla con la conservación, y una por regla o flag con sus casos (para la evidencia)."""
    conservation, rules = [], []
    for name, st in results.items():
        conservation.append({"tabla": name, "bronze": st["rows_read"], "silver": st["rows_written"],
                             "quarantine": st["rows_rejected"], "versiones_reemplazadas": st["rows_duplicated"],
                             "conserva": st["conserva"]})
        rules += [{"tabla": name, "regla": code, "tipo": "bloqueante", "casos": n} for code, n in st["errors"].items()]
        rules += [{"tabla": name, "regla": flag, "tipo": "flag", "casos": n} for flag, n in st["flags"].items()]
    return conservation, rules
