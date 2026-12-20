"""Reglas de calidad de los maestros, la facturación y los tickets (sección 6.5 del diseño, R4 y R8 a R15).

Siguen el mismo criterio que quality.py ("marcar en vez de descartar"):
  - Bloqueantes (`err_<regla>`): lo que no se puede interpretar o vincular. El código va a `dq_errors` y el
    registro termina en quarantine: ticket sin severidad o sin fecha de creación (R1, son clave en Gold y en
    Cassandra), organización inexistente (R4), moneda desconocida o tasa de cambio inválida (R8).
  - Correcciones con flag: el valor se corrige y el original queda en Bronze (R9, R10, R11, R15).
  - Flags: el registro sigue igual y Gold decide cómo usarlo (R12, R13, R14).
Cada función recibe un DataFrame y le agrega columnas; ninguna borra filas.
"""
from pyspark.sql import functions as F

VALID_CURRENCIES = ("USD", "EUR", "ARS")

# Código que se escribe en dq_errors para cada columna bloqueante de Silver batch.
BLOCKING = {
    "err_missing_key": "R1_missing_key",
    "err_orphan_org": "R4_orphan_org_id",
    "err_unknown_currency": "R8_unknown_currency",
    "err_invalid_fx_rate": "R8_invalid_exchange_rate",
}


def norm_lower(col):
    """Texto categórico normalizado: sin espacios en los bordes y en minúsculas (regiones, servicios, severidad)."""
    return F.lower(F.trim(F.col(col)))


def r1_required(df, *cols):
    """Bloqueante: columnas que forman la clave del mart y de la tabla de Cassandra. Cassandra rechaza una
    clave nula y el grano de Gold no la admite, así que el registro va a quarantine."""
    missing = F.lit(False)
    for c in cols:
        missing = missing | F.col(c).isNull()
    return df.withColumn("err_missing_key", missing)


def r4_org_exists(df, dim_org):
    """Bloqueante: la organización tiene que existir en dim_org. Left join con broadcast (dim_org tiene 80 filas)."""
    orgs = dim_org.select("org_id", F.lit(True).alias("_org_found"))
    return (df.join(F.broadcast(orgs), "org_id", "left")
              .withColumn("err_orphan_org", F.col("_org_found").isNull())
              .drop("_org_found"))


def r8_currency_valid(df):
    """Bloqueante: moneda conocida y tasa de cambio positiva. Sin eso no se puede pasar a USD.
    La moneda se normaliza a mayúsculas antes de comparar."""
    currency = F.upper(F.trim(F.col("currency")))
    return (df.withColumn("currency", currency)
              .withColumn("err_unknown_currency", F.coalesce(~currency.isin(*VALID_CURRENCIES), F.lit(True)))
              .withColumn("err_invalid_fx_rate",
                          F.coalesce(F.col("exchange_rate_to_usd") <= 0, F.lit(True))
                          & (F.coalesce(currency, F.lit("")) != "USD")))


def r9_usd_rate(df):
    """Corrección con flag (A3): una factura en USD tiene tasa 1. Las 160 de la muestra traen otra; se fuerza a 1
    en `fx_rate_applied` y se marca `fx_suspect`. Las demás monedas usan su tasa (USD = monto * tasa)."""
    usd = F.col("currency") == "USD"
    return (df.withColumn("fx_suspect", usd & F.coalesce(F.col("exchange_rate_to_usd") != 1.0, F.lit(True)))
              .withColumn("fx_rate_applied", F.when(usd, F.lit(1.0)).otherwise(F.col("exchange_rate_to_usd"))))


def credits_default(df):
    """`credits` nulo significa que no hubo créditos: pasa a 0 y se marca `credits_imputed` (sección 7.2)."""
    return (df.withColumn("credits_imputed", F.col("credits").isNull())
              .withColumn("credits", F.coalesce(F.col("credits"), F.lit(0.0))))


def r11_credit_note(df):
    """Corrección con flag (D17, A6): subtotal negativo = nota de crédito. El impuesto llega siempre positivo
    (es el 21 % del valor absoluto del subtotal), así que toma el signo del subtotal y la nota resta completa."""
    neg = F.coalesce(F.col("subtotal") < 0, F.lit(False))
    return (df.withColumn("is_credit_note", neg)
              .withColumn("taxes", F.when(neg, -F.abs(F.col("taxes"))).otherwise(F.col("taxes"))))


def r12_credits_exceed_subtotal(df):
    """Flag: hay créditos y superan al subtotal. Se conserva; en la muestra son 9 notas de crédito (A6).
    Se exige credits > 0: una nota de crédito sin créditos (0) no "excede" nada aunque 0 sea mayor que un
    subtotal negativo."""
    return df.withColumn("credits_exceed_subtotal",
                         F.coalesce((F.col("credits") > 0) & (F.col("credits") > F.col("subtotal")), F.lit(False)))


def r10_range(df, col, low, high, flag):
    """Corrección con flag: un valor fuera de [low, high] pasa a nulo y se marca. Se usa para CSAT (1 a 5) y
    NPS (-100 a 100). El valor original queda en Bronze."""
    out = F.col(col).isNotNull() & ~F.col(col).between(low, high)
    return (df.withColumn(flag, out)
              .withColumn(col, F.when(out, F.lit(None).cast("double")).otherwise(F.col(col))))


def r13_ticket_before_signup(df, dim_org):
    """Flag (D18): ticket anterior al alta de la organización. El maestro es una foto actual; se marca y no se descarta."""
    signup = dim_org.select("org_id", F.col("signup_date").alias("_signup_date"))
    return (df.join(F.broadcast(signup), "org_id", "left")
              .withColumn("is_before_org_signup", F.coalesce(F.col("created_at") < F.col("_signup_date"), F.lit(False)))
              .drop("_signup_date"))


def r13_login_before_created(df):
    """Flag (D18): último login anterior al alta del usuario."""
    return df.withColumn("is_login_before_created",
                         F.coalesce(F.col("last_login") < F.col("created_at"), F.lit(False)))


def r14_csat_on_open(df):
    """Flag (D20): el CSAT se mide al cerrar. Un ticket abierto (sin resolved_at) con CSAT se marca y su CSAT no
    entra en el promedio de Gold."""
    is_open = F.col("resolved_at").isNull()
    return (df.withColumn("is_open", is_open)
              .withColumn("csat_on_open_ticket", is_open & F.col("csat").isNotNull()))


def r15_enterprise(df):
    """Corrección con flag (D19, A7): `plan_tier` define si un cliente es enterprise. `is_enterprise` se recalcula
    y la diferencia con el valor de la fuente se marca."""
    derived = F.coalesce(F.col("plan_tier") == "enterprise", F.lit(False))
    return (df.withColumn("enterprise_flag_mismatch", F.coalesce(F.col("is_enterprise") != derived, F.lit(False)))
              .withColumn("is_enterprise", derived))


def flag_counts(df, flags):
    """Casos por flag o regla bloqueante (para el reporte de calidad)."""
    if not flags:
        return {}
    row = df.agg(*[F.sum(F.col(c).cast("int")).alias(c) for c in flags]).first().asDict()
    return {c: row[c] or 0 for c in flags}
