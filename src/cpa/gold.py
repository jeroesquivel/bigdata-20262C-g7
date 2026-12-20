"""Gold: marts de FinOps, Soporte y Producto (consigna 7.3; sección 8 del diseño).

| Mart                        | Grano                               | Consulta |
| org_daily_usage_by_service  | org_id, usage_date, service         | P1       |
| top_services_by_org_14d     | org_id, as_of_date, rank            | P2       |
| tickets_by_severity_date    | severity, ticket_date               | P3       |
| tickets_by_org_date         | org_id, ticket_date, severity       |          |
| revenue_by_org_month        | org_id, month                       | P4       |
| genai_tokens_by_org_date    | org_id, usage_date                  | P5       |
| cost_anomaly_mart           | org_id, usage_date, service         | (anomalies.py) |

Cada mart es un groupBy con agregados que Spark ejecuta como MapReduce: HashAggregate parcial (combiner)
-> Exchange hashpartitioning (shuffle, 8 particiones) -> HashAggregate final (reduce).
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from cpa import lake

GRAIN = ["org_id", "usage_date", "service"]


def metric_sum(metric):
    """Suma de value_num de una métrica; 0 si el grupo no tiene esa métrica (o si todos sus valores son nulos)."""
    return F.coalesce(F.sum(F.when(F.col("metric") == metric, F.col("value_num"))), F.lit(0.0))


def build_org_daily_usage(silver_events):
    """Los costos negativos (R5, menores a -0,01 según la config) van aparte y no se suman en
    daily_cost_usd (A2). Los que están entre -0,01 y 0 sí se suman: el umbral sale de la config, no de cero.
    genai_tokens y carbon_kg quedan nulos si ningún evento del grupo los midió (eventos v1, D14):
    "no se midió" no es lo mismo que cero. F.sum ya devuelve nulo cuando todos los valores son nulos."""
    neg = F.col("is_negative_cost")
    return (silver_events
            .withColumn("usage_date", F.col("event_date"))
            .groupBy(*GRAIN)
            .agg(F.round(F.sum(F.when(~neg, F.col("cost_usd_increment")).otherwise(0.0)), 6).alias("daily_cost_usd"),
                 F.round(F.sum(F.when(neg, F.col("cost_usd_increment")).otherwise(0.0)), 6).alias("negative_cost_usd"),
                 F.sum(neg.cast("int")).alias("negative_cost_events"),
                 metric_sum("requests").alias("requests"),
                 metric_sum("cpu_hours").alias("cpu_hours"),
                 metric_sum("storage_gb_hours").alias("storage_gb_hours"),
                 F.sum("genai_tokens").alias("genai_tokens"),
                 F.round(F.sum("carbon_kg"), 6).alias("carbon_kg"),
                 F.count("*").alias("event_count")))


def validate(spark, cfg, silver_events):
    """Unicidad del grano y conciliación del costo contra Silver."""
    mart = spark.read.parquet(lake.zone_path(cfg, "gold", "org_daily_usage_by_service"))
    rows = mart.count()
    distinct_keys = mart.select(*GRAIN).distinct().count()
    g = mart.agg(F.sum("daily_cost_usd"), F.sum("negative_cost_usd"), F.sum("negative_cost_events"),
                 F.sum("event_count")).first()
    s = silver_events.agg(F.sum("cost_usd_increment"), F.sum(F.col("is_negative_cost").cast("int")), F.count("*")).first()
    diff = abs((g[0] + g[1]) - s[0])
    return {"rows": rows, "distinct_keys": distinct_keys, "grain_unique": rows == distinct_keys,
            "gold_cost_total": round(g[0] + g[1], 4), "silver_cost_total": round(s[0], 4),
            "cost_diff": round(diff, 6), "cost_reconciles": diff < 0.01,   # tolerancia por el redondeo a 6 decimales
            "gold_negative_events": g[2], "silver_negative_events": s[1],
            "gold_event_count": g[3], "silver_events": s[2]}


def run_gold(spark, cfg, run_log):
    with run_log.stage("gold.org_daily_usage_by_service") as st:
        silver_events = spark.read.parquet(lake.zone_path(cfg, "silver", "usage_events"))
        mart = build_org_daily_usage(silver_events)
        # Un solo archivo: con unas 11.000 filas, los 8 archivos del shuffle serían archivos chicos.
        lake.write_parquet(cfg, mart, lake.zone_path(cfg, "gold", "org_daily_usage_by_service"),
                           num_files=1, replace_all=True)
        checks = validate(spark, cfg, silver_events)
        st.update({"rows_read": checks["silver_events"], "rows_written": checks["rows"], **checks})
    return {"checks": checks, "mart_df": mart, "stage": st}


# ------------------------------------------------------------------------------------------------------------
# Marts de la entrega final (consigna 7.3). Cada build_* es una transformación sin E/S que se prueba aparte;
# run_gold_marts los escribe y valida. Las métricas que responden una consulta (tasas, promedios, ranking) se
# calculan acá y no en el cliente de Cassandra: el serving devuelve la respuesta tal cual (C10, C11).
# ------------------------------------------------------------------------------------------------------------

def build_revenue_by_org_month(billing):
    """FinOps, grano (org_id, month). revenue_usd = (subtotal - credits + taxes) * tasa (diseño, sección 8).
    Las notas de crédito ya traen el impuesto con signo (R11), así que restan completas.
    Con la muestra hay una factura por organización y mes; si hubiera más, fx_rate_applied es el promedio."""
    return (billing.groupBy("org_id", "month")
            .agg(F.round(F.sum("subtotal_usd"), 2).alias("subtotal_usd"),
                 F.round(F.sum("credits_usd"), 2).alias("credits_usd"),
                 F.round(F.sum("taxes_usd"), 2).alias("taxes_usd"),
                 F.round(F.sum("revenue_usd"), 2).alias("revenue_usd"),
                 F.array_join(F.array_sort(F.collect_set("currency")), ",").alias("currency"),
                 F.round(F.avg("fx_rate_applied"), 6).alias("fx_rate_applied"),
                 F.count("*").alias("invoices"),
                 F.sum(F.col("is_credit_note").cast("int")).alias("credit_notes"),
                 F.sum(F.col("fx_suspect").cast("int")).alias("fx_suspect_invoices"),
                 F.sum(F.col("credits_exceed_subtotal").cast("int")).alias("credits_exceed_subtotal_invoices")))


def _ticket_metrics(tickets_col, breached_col, csat_sum_col, csat_n_col):
    """Tasas y promedios a partir de conteos y sumas: así se pueden re-agregar sin promediar promedios."""
    return [F.when(F.col(tickets_col) > 0, F.round(F.col(breached_col) / F.col(tickets_col), 4)).alias("sla_breach_rate"),
            F.when(F.col(csat_n_col) > 0, F.round(F.col(csat_sum_col) / F.col(csat_n_col), 4)).alias("csat_avg")]


def build_tickets_by_org_date(tickets):
    """Soporte, grano (org_id, ticket_date, severity). El CSAT promedio usa solo tickets cerrados con CSAT válido
    (R14, D20); csat_sum y csat_n quedan para poder sumar a otro grano."""
    closed_csat = F.when(~F.col("is_open"), F.col("csat"))
    base = (tickets.groupBy("org_id", "ticket_date", "severity")
            .agg(F.count("*").alias("tickets"),
                 F.sum(F.col("is_open").cast("int")).alias("open_tickets"),
                 F.sum(F.coalesce(F.col("sla_breached"), F.lit(False)).cast("int")).alias("sla_breached"),
                 F.coalesce(F.sum(closed_csat), F.lit(0.0)).alias("csat_sum"),
                 F.count(closed_csat).alias("csat_n")))
    return base.select("*", *_ticket_metrics("tickets", "sla_breached", "csat_sum", "csat_n"))


def build_tickets_by_severity_date(tickets_by_org):
    """Soporte, grano (severity, ticket_date), para P3 (A5: global por día). Se suma desde el mart por organización
    (conteos, no tasas) y se completa el calendario: cada severidad tiene una fila por día entre el primer y el
    último ticket, con 0 tickets si no hubo. Así P3 devuelve los 30 días aunque alguno no tenga críticos."""
    bounds = tickets_by_org.agg(F.min("ticket_date").alias("d0"), F.max("ticket_date").alias("d1"))
    calendar = bounds.select(F.explode(F.sequence("d0", "d1")).alias("ticket_date"))
    grid = calendar.crossJoin(tickets_by_org.select("severity").distinct())
    agg = (tickets_by_org.groupBy("severity", "ticket_date")
           .agg(F.sum("tickets").alias("tickets"), F.sum("open_tickets").alias("open_tickets"),
                F.sum("sla_breached").alias("sla_breached"), F.sum("csat_sum").alias("csat_sum"),
                F.sum("csat_n").alias("csat_n"), F.count("*").alias("orgs_with_tickets")))
    filled = (grid.join(agg, ["severity", "ticket_date"], "left")
              .fillna(0, subset=["tickets", "open_tickets", "sla_breached", "csat_n", "orgs_with_tickets"])
              .fillna(0.0, subset=["csat_sum"]))
    return filled.select("*", *_ticket_metrics("tickets", "sla_breached", "csat_sum", "csat_n"))


def build_genai_tokens_by_org_date(silver_events):
    """Producto/GenAI, grano (org_id, usage_date). Solo eventos del servicio genai.
    genai_cost_usd: costo del día sin los costos menores a -0,01 (mismo criterio que daily_cost_usd, A2).
    genai_tokens es nulo si ningún evento del día lo midió (v1, D14). cost_per_1k_tokens usa solo el costo de los
    eventos que midieron tokens, para no dividir costo de eventos v1 por tokens de eventos v2."""
    g = silver_events.where(F.col("service") == "genai")
    ok_cost = F.when(~F.col("is_negative_cost"), F.col("cost_usd_increment")).otherwise(0.0)
    with_tokens = F.col("genai_tokens").isNotNull()
    out = (g.groupBy("org_id", F.col("event_date").alias("usage_date"))
           .agg(F.sum("genai_tokens").alias("genai_tokens"),
                F.round(F.sum(ok_cost), 6).alias("genai_cost_usd"),
                F.round(F.sum(F.when(with_tokens, ok_cost)), 6).alias("_cost_with_tokens"),
                F.count("*").alias("genai_events"),
                F.count("genai_tokens").alias("events_with_tokens")))
    return (out.withColumn("cost_per_1k_tokens",
                           F.when(F.col("genai_tokens") > 0,
                                  F.round(1000 * F.col("_cost_with_tokens") / F.col("genai_tokens"), 6)))
               .withColumn("tokens_measured", F.col("events_with_tokens") > 0)
               .drop("_cost_with_tokens"))


def build_top_services_by_org_14d(daily, window_days=14):
    """Ranking precalculado para P2 (C10, D31). Grano (org_id, as_of_date, rank).

    Para cada organización y cada día `d` del período: costo de cada servicio entre d - 13 y d, y su posición.
    En MapReduce: cada fila del mart (map) se emite para los 14 días de corte que la incluyen (explode de la
    secuencia usage_date .. usage_date + 13); el reduce suma por (org_id, as_of_date, service). Después se completa
    la grilla organización × día × servicio con costo 0, así cada partición tiene siempre todos los servicios y
    una recarga nunca deja ranks viejos. Desempate por nombre de servicio para que el orden sea estable."""
    bounds = daily.agg(F.min("usage_date").alias("d0"), F.max("usage_date").alias("d1")).first()
    d0, d1 = bounds["d0"], bounds["d1"]
    emitted = (daily.select("org_id", "service", "usage_date", "daily_cost_usd",
                            F.explode(F.sequence("usage_date", F.date_add("usage_date", window_days - 1))).alias("as_of_date"))
               .where(F.col("as_of_date") <= F.lit(d1)))
    summed = (emitted.groupBy("org_id", "as_of_date", "service")
              .agg(F.round(F.sum("daily_cost_usd"), 6).alias("cost_usd_14d"),
                   F.count("*").alias("days_with_usage")))
    spark = daily.sparkSession
    calendar = spark.range(1).select(F.explode(F.sequence(F.lit(d0), F.lit(d1))).alias("as_of_date"))
    grid = (daily.select("org_id").distinct().crossJoin(calendar)
            .crossJoin(daily.select("service").distinct()))
    full = (grid.join(summed, ["org_id", "as_of_date", "service"], "left")
            .fillna(0.0, subset=["cost_usd_14d"]).fillna(0, subset=["days_with_usage"]))
    w = Window.partitionBy("org_id", "as_of_date").orderBy(F.col("cost_usd_14d").desc(), F.col("service").asc())
    return (full.withColumn("rank", F.row_number().over(w))
                .withColumn("window_start", F.date_sub("as_of_date", window_days - 1))
                .withColumn("window_end", F.col("as_of_date"))
                .withColumn("window_complete", F.col("window_start") >= F.lit(d0))
                .select("org_id", "as_of_date", "rank", "service", "cost_usd_14d", "days_with_usage",
                        "window_start", "window_end", "window_complete"))


def grain_check(df, grain):
    rows = df.count()
    return {"rows": rows, "grain_unique": rows == df.select(*grain).distinct().count()}


def run_gold_marts(spark, cfg, run_log):
    """Escribe y valida los marts de revenue, tickets, GenAI y el ranking de P2. Requiere Silver y el mart diario."""
    out = {}
    silver = lambda t: spark.read.parquet(lake.zone_path(cfg, "silver", t))   # noqa: E731
    gold_path = lambda t: lake.zone_path(cfg, "gold", t)                     # noqa: E731

    def write(name, df):
        lake.write_parquet(cfg, df, gold_path(name), num_files=1, replace_all=True)
        return spark.read.parquet(gold_path(name))

    with run_log.stage("gold.revenue_by_org_month") as st:
        billing = silver("billing")
        mart = write("revenue_by_org_month", build_revenue_by_org_month(billing))
        g = mart.agg(F.sum("revenue_usd"), F.sum("invoices")).first()
        s = billing.agg(F.sum("revenue_usd"), F.count("*")).first()
        st.update({"rows_read": s[1], **grain_check(mart, ["org_id", "month"]),
                   "revenue_usd_gold": round(g[0], 2), "revenue_usd_silver": round(s[0], 2),
                   # tolerancia: medio centavo por fila, por el redondeo a 2 decimales del mart
                   "reconciles": abs(g[0] - s[0]) <= 0.005 * mart.count() and g[1] == s[1]})
        st["rows_written"] = st["rows"]
        out["revenue_by_org_month"] = st   # la misma fila del run log: al salir del with suma duration_s y status

    with run_log.stage("gold.tickets") as st:
        tickets = silver("tickets")
        by_org = write("tickets_by_org_date", build_tickets_by_org_date(tickets))
        by_sev = write("tickets_by_severity_date", build_tickets_by_severity_date(by_org))
        n_tickets = tickets.count()
        st.update({"rows_read": n_tickets,
                   "by_org": grain_check(by_org, ["org_id", "ticket_date", "severity"]),
                   "by_severity": grain_check(by_sev, ["severity", "ticket_date"]),
                   "tickets_by_org_sum": by_org.agg(F.sum("tickets")).first()[0],
                   "tickets_by_severity_sum": by_sev.agg(F.sum("tickets")).first()[0],
                   "breached_silver": tickets.where("sla_breached").count(),
                   "breached_gold": by_sev.agg(F.sum("sla_breached")).first()[0]})
        st["reconciles"] = (st["tickets_by_org_sum"] == st["tickets_by_severity_sum"] == n_tickets
                            and st["breached_silver"] == st["breached_gold"])
        st["rows_written"] = st["by_org"]["rows"] + st["by_severity"]["rows"]
        out["tickets"] = st   # la misma fila del run log: al salir del with suma duration_s y status

    with run_log.stage("gold.genai_tokens_by_org_date") as st:
        events = silver("usage_events")
        mart = write("genai_tokens_by_org_date", build_genai_tokens_by_org_date(events))
        daily = spark.read.parquet(gold_path("org_daily_usage_by_service"))
        g = mart.agg(F.sum("genai_cost_usd"), F.sum("genai_tokens")).first()
        d = daily.where("service = 'genai'").agg(F.sum("daily_cost_usd"), F.sum("genai_tokens")).first()
        st.update({"rows_read": events.where("service = 'genai'").count(), **grain_check(mart, ["org_id", "usage_date"]),
                   "genai_cost_usd": round(g[0], 4), "genai_cost_usd_daily_mart": round(d[0], 4),
                   "genai_tokens": g[1], "genai_tokens_daily_mart": d[1],
                   "days_with_tokens": mart.where("tokens_measured").count()})
        st["reconciles"] = abs(g[0] - d[0]) < 0.01 and g[1] == d[1]
        st["rows_written"] = st["rows"]
        out["genai_tokens_by_org_date"] = st   # la misma fila del run log: al salir del with suma duration_s y status

    with run_log.stage("gold.top_services_by_org_14d") as st:
        daily = spark.read.parquet(gold_path("org_daily_usage_by_service"))
        ranking = write("top_services_by_org_14d", build_top_services_by_org_14d(daily))
        n_services = daily.select("service").distinct().count()
        per_partition = ranking.groupBy("org_id", "as_of_date").agg(F.count("*").alias("n"), F.max("rank").alias("mx"))
        last = ranking.agg(F.max("as_of_date")).first()[0]
        rank_sum = ranking.where(F.col("as_of_date") == last).agg(F.sum("cost_usd_14d")).first()[0]
        window_sum = daily.where(F.col("usage_date") > F.date_sub(F.lit(last), 14)).agg(F.sum("daily_cost_usd")).first()[0]
        st.update({"rows_read": daily.count(), **grain_check(ranking, ["org_id", "as_of_date", "rank"]),
                   "services": n_services,
                   "partitions": per_partition.count(),
                   "partitions_complete": per_partition.where((F.col("n") == n_services) & (F.col("mx") == n_services)).count(),
                   "last_as_of_date": str(last), "ranking_cost_last_window": round(rank_sum, 4),
                   "daily_cost_last_window": round(window_sum, 4)})
        st["reconciles"] = (st["partitions"] == st["partitions_complete"]
                            and abs(rank_sum - window_sum) < 0.01)
        st["rows_written"] = st["rows"]
        out["top_services_by_org_14d"] = st   # la misma fila del run log: al salir del with suma duration_s y status
    return out
