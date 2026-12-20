"""Gold: grano único, costos negativos aparte y nulos de v1 (src/cpa/gold.py)."""
from datetime import date

from cpa.gold import GRAIN, build_org_daily_usage

SILVER_DDL = ("org_id STRING, event_date DATE, service STRING, metric STRING, value_num DOUBLE, "
              "cost_usd_increment DOUBLE, is_negative_cost BOOLEAN, genai_tokens BIGINT, carbon_kg DOUBLE")


def test_mart_grano_y_agregados(spark):
    d = date(2025, 8, 1)
    rows = [
        ("org_a", d, "compute", "requests", 10.0, 1.0, False, None, 0.01),
        ("org_a", d, "compute", "cpu_hours", 2.0, 3.0, False, None, 0.02),
        ("org_a", d, "compute", "requests", 5.0, -4.0, True, None, None),    # costo negativo (R5): va aparte
        ("org_a", d, "compute", "requests", None, -0.005, False, None, None),  # entre -0,01 y 0: se suma
        ("org_a", d, "genai", "requests", 1.0, 2.0, False, 500, 0.1),
        ("org_b", d, "compute", "requests", 7.0, 1.0, False, None, None),     # evento v1: sin carbon_kg
    ]
    mart = build_org_daily_usage(spark.createDataFrame(rows, SILVER_DDL))
    assert mart.count() == mart.select(*GRAIN).distinct().count() == 3

    a = mart.where("org_id = 'org_a' AND service = 'compute'").first()
    assert a["daily_cost_usd"] == 3.995 and a["negative_cost_usd"] == -4.0 and a["negative_cost_events"] == 1
    assert (a["requests"], a["cpu_hours"], a["storage_gb_hours"], a["event_count"]) == (15.0, 2.0, 0.0, 4)
    assert a["carbon_kg"] == 0.03 and a["genai_tokens"] is None      # ningún evento de compute midió tokens

    assert mart.where("service = 'genai'").first()["genai_tokens"] == 500
    b = mart.where("org_id = 'org_b'").first()
    assert b["carbon_kg"] is None                                     # D14: "no se midió" no es cero


# ---------------------------------------------------------------- marts de la entrega final

def test_revenue_resta_notas_de_credito(spark):
    from cpa.gold import build_revenue_by_org_month
    m = date(2025, 7, 1)
    rows = [("a", m, "USD", 1.0, 100.0, 0.0, 21.0, 121.0, False, True, False),
            ("a", date(2025, 8, 1), "ARS", 0.002, -0.1, 0.12, -0.021, -0.241, True, False, True)]
    ddl = ("org_id STRING, month DATE, currency STRING, fx_rate_applied DOUBLE, subtotal_usd DOUBLE, "
           "credits_usd DOUBLE, taxes_usd DOUBLE, revenue_usd DOUBLE, is_credit_note BOOLEAN, fx_suspect BOOLEAN, "
           "credits_exceed_subtotal BOOLEAN")
    out = {r["month"]: r for r in build_revenue_by_org_month(spark.createDataFrame(rows, ddl)).collect()}
    assert out[m]["revenue_usd"] == 121.0 and out[m]["fx_suspect_invoices"] == 1
    assert out[date(2025, 8, 1)]["revenue_usd"] == -0.24 and out[date(2025, 8, 1)]["credit_notes"] == 1


TICKETS_SILVER_DDL = "org_id STRING, ticket_date DATE, severity STRING, is_open BOOLEAN, csat DOUBLE, sla_breached BOOLEAN"


def test_tickets_csat_solo_cerrados_y_tasas_sumadas_desde_conteos(spark):
    from cpa.gold import build_tickets_by_org_date, build_tickets_by_severity_date
    d1, d3 = date(2025, 8, 1), date(2025, 8, 3)
    rows = [("a", d1, "critical", False, 4.0, True),
            ("a", d1, "critical", True, 1.0, False),     # abierto: su CSAT no cuenta (R14)
            ("b", d1, "critical", False, 2.0, False),
            ("b", d1, "critical", False, None, False),
            ("a", d3, "low", False, 5.0, False)]
    by_org = build_tickets_by_org_date(spark.createDataFrame(rows, TICKETS_SILVER_DDL))
    a = by_org.where("org_id = 'a' AND severity = 'critical'").first()
    assert (a["tickets"], a["open_tickets"], a["sla_breached"], a["sla_breach_rate"], a["csat_avg"]) == (2, 1, 1, 0.5, 4.0)

    by_sev = {(r["severity"], r["ticket_date"]): r for r in build_tickets_by_severity_date(by_org).collect()}
    c = by_sev[("critical", d1)]
    # 1 breach en 4 tickets (no el promedio de 0,5 y 0); CSAT (4 + 2) / 2.
    assert (c["tickets"], c["sla_breach_rate"], c["csat_avg"], c["orgs_with_tickets"]) == (4, 0.25, 3.0, 2)
    # Calendario completo: el 2 de agosto existe para cada severidad, con 0 tickets y tasa nula.
    vacio = by_sev[("critical", date(2025, 8, 2))]
    assert vacio["tickets"] == 0 and vacio["sla_breach_rate"] is None
    assert len(by_sev) == 2 * 3                                    # 2 severidades x 3 días


def test_genai_tokens_nulos_en_v1_y_costo_por_mil(spark):
    from cpa.gold import build_genai_tokens_by_org_date
    d1, d2 = date(2025, 7, 10), date(2025, 8, 1)
    rows = [("a", d1, "genai", 2.0, False, None),         # v1: sin tokens
            ("a", d2, "genai", 1.0, False, 500),
            ("a", d2, "genai", 1.0, False, 1500),
            ("a", d2, "genai", -3.0, True, None),        # costo negativo (R5): no suma
            ("a", d2, "compute", 9.0, False, None)]      # otro servicio: no entra
    ddl = "org_id STRING, event_date DATE, service STRING, cost_usd_increment DOUBLE, is_negative_cost BOOLEAN, genai_tokens BIGINT"
    out = {r["usage_date"]: r for r in build_genai_tokens_by_org_date(spark.createDataFrame(rows, ddl)).collect()}
    assert out[d1]["genai_tokens"] is None and not out[d1]["tokens_measured"] and out[d1]["cost_per_1k_tokens"] is None
    assert (out[d2]["genai_tokens"], out[d2]["genai_cost_usd"], out[d2]["genai_events"]) == (2000, 2.0, 3)
    assert out[d2]["cost_per_1k_tokens"] == 1.0


def test_ranking_top_servicios_14_dias(spark):
    from cpa.gold import build_top_services_by_org_14d
    start = date(2025, 8, 1)
    rows = []
    for i in range(16):                                   # 16 días: la ventana del día 16 deja afuera los dos primeros
        d = date.fromordinal(start.toordinal() + i)
        rows += [("a", d, "compute", 1.0), ("a", d, "storage", 2.0 if i >= 2 else 50.0)]
    rows.append(("a", start, "genai", 0.5))               # genai solo el primer día
    rows.append(("b", start, "compute", 0.0))
    ddl = "org_id STRING, usage_date DATE, service STRING, daily_cost_usd DOUBLE"
    rk = build_top_services_by_org_14d(spark.createDataFrame(rows, ddl))
    assert rk.count() == rk.select("org_id", "as_of_date", "rank").distinct().count() == 2 * 16 * 3

    last = date(2025, 8, 16)
    top = [(r["rank"], r["service"], r["cost_usd_14d"], r["days_with_usage"])
           for r in rk.where(f"org_id = 'a' AND as_of_date = '{last}'").orderBy("rank").collect()]
    # Del 3 al 16 de agosto: storage 14 x 2, compute 14 x 1, genai 0 (sin uso en la ventana, igual aparece).
    assert top == [(1, "storage", 28.0, 14), (2, "compute", 14.0, 14), (3, "genai", 0.0, 0)]

    first = rk.where(f"org_id = 'a' AND as_of_date = '{start}'").orderBy("rank").first()
    assert first["service"] == "storage" and first["cost_usd_14d"] == 50.0 and not first["window_complete"]
    # Empate (todo en 0): el orden es por nombre de servicio, siempre igual.
    b = [r["service"] for r in rk.where(f"org_id = 'b' AND as_of_date = '{last}'").orderBy("rank").collect()]
    assert b == ["compute", "genai", "storage"]
