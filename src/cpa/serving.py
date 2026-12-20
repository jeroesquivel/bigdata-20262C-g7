"""Serving en Cassandra: AstraDB o, como plan B, un Cassandra local en Docker (D9, D25, D27, D31, D32).

- El esquema (cql/01_schema.cql) se ejecuta con cassandra-driver, un cliente CQL de Python.
- Cada mart de Gold se carga con spark-cassandra-connector: Spark escribe el DataFrame en paralelo, por
  partición. En Cassandra un INSERT es un upsert por clave primaria, así que re-cargar no duplica (D7).
- Las consultas P1 a P5 usan sentencias preparadas: el valor de cada parámetro viaja aparte del texto CQL.
- Query-first (C10, C11): cada consulta lee una sola partición y devuelve la respuesta tal cual. El cliente no
  suma, no filtra y no ordena; lo que haga falta calcular ya viene calculado desde Gold.
- La conexión se reintenta con espera creciente (C12); cada intento fallido queda en el run log.
"""
import os
import re
import time
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import functions as F

from cpa import lake
from cpa.config import REPO_ROOT, astra_secrets, serving_target

# Tabla de Cassandra -> (tabla de Gold, filtro antes de cargar, vaciar antes de cargar)
# Tabla de Cassandra -> (mart de Gold, filtro). Una carga completa vacía la tabla antes (TRUNCATE): Gold se
# recalcula entero en cada corrida (D7), así que una clave que salió de Gold (un ticket que cambió de severidad,
# una fila que dejó de ser anomalía, D26) tampoco tiene que quedar en Cassandra.
SERVING_TABLES = {
    "org_daily_usage_by_service": ("org_daily_usage_by_service", None),   # P1
    "top_services_by_org_14d": ("top_services_by_org_14d", None),         # P2
    "tickets_by_severity_date": ("tickets_by_severity_date", None),       # P3
    "revenue_by_org_month": ("revenue_by_org_month", None),               # P4
    "genai_tokens_by_org_date": ("genai_tokens_by_org_date", None),       # P5
    "tickets_by_org_date": ("tickets_by_org_date", None),                 # Soporte por organización
    # Solo las anomalías marcadas, así el cliente no filtra (C11).
    "cost_anomalies_by_org": ("cost_anomaly_mart", "is_cost_anomaly"),
}
TRUNCATE_TIMEOUT_S = 120   # TRUNCATE espera a todas las réplicas; el timeout por defecto del driver (10 s) no alcanza


def astra_available():
    """True si están el token y el bundle de AstraDB (en Colab se cargan desde Colab Secrets)."""
    return serving_target() == "astra"


# ------------------------------------------------------------------------------------------- conexión

def with_retries(fn, attempts, backoff_s, retry_on, sleep=time.sleep, log=None):
    """Llama a fn hasta `attempts` veces. Entre intentos espera backoff_s, 2*backoff_s, 4*backoff_s...
    Solo reintenta las excepciones de `retry_on` (red, timeouts); cualquier otra se propaga enseguida.
    Cada intento fallido se agrega a `log` (si se pasa una lista)."""
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except retry_on as e:
            if log is not None:
                log.append({"attempt": attempt, "error": f"{type(e).__name__}: {e}"[:300]})
            if attempt == attempts:
                raise
            sleep(backoff_s * 2 ** (attempt - 1))


def retryable_errors():
    from cassandra import OperationTimedOut
    from cassandra.cluster import NoHostAvailable
    return (NoHostAvailable, OperationTimedOut, ConnectionError, TimeoutError)


def _connect(cfg, target):
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster
    keyspace = cfg.get("serving", "keyspace")
    if target == "astra":
        token, bundle = astra_secrets()
        # AstraDB habla el protocolo v4; fijarlo evita que el driver pruebe versiones más nuevas y avise al bajar.
        cluster = Cluster(cloud={"secure_connect_bundle": bundle, "connect_timeout": 30}, protocol_version=4,
                          auth_provider=PlainTextAuthProvider("token", token))
    else:
        host, port = cassandra_host_port()
        cluster = Cluster([host], port=port, protocol_version=4, connect_timeout=15)
    try:
        if target == "astra":
            return cluster, cluster.connect(keyspace)
        session = cluster.connect()
        # En AstraDB el keyspace se crea desde el portal; en Cassandra local, con este archivo.
        run_cql_file(session, REPO_ROOT / "cql" / "00_keyspace_local.cql")
        session.set_keyspace(keyspace)
        return cluster, session
    except Exception:
        cluster.shutdown()   # un intento fallido no deja conexiones ni hilos abiertos antes del reintento
        raise


def cassandra_host_port():
    return os.environ.get("CPA_CASSANDRA_HOST", "127.0.0.1"), int(os.environ.get("CPA_CASSANDRA_PORT", "9042"))


def cql_session(cfg, attempts_log=None):
    """(cluster, session) contra el destino configurado, con reintentos (serving.connect_retries)."""
    target = serving_target()
    if target is None:
        raise RuntimeError("No hay destino de serving: faltan las credenciales de AstraDB o CPA_CASSANDRA_HOST")
    return with_retries(lambda: _connect(cfg, target),
                        attempts=int(cfg.get("serving", "connect_retries", 3)),
                        backoff_s=float(cfg.get("serving", "retry_backoff_s", 2)),
                        retry_on=retryable_errors(), log=attempts_log)


def split_cql(text):
    """Sentencias de un archivo .cql (separadas por ';'), sin comentarios."""
    text = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in text.split(";") if s.strip()]


def run_cql_file(session, path):
    """Ejecuta un archivo .cql sentencia por sentencia. Devuelve cuántas ejecutó."""
    statements = split_cql(Path(path).read_text(encoding="utf-8"))
    for stmt in statements:
        session.execute(stmt)
    return len(statements)


# ------------------------------------------------------------------------------------------- carga

def table_columns(session, cfg, table):
    """Columnas de la tabla de Cassandra, leídas de los metadatos del cluster."""
    ks = cfg.get("serving", "keyspace")
    session.cluster.refresh_table_metadata(ks, table)
    return list(session.cluster.metadata.keyspaces[ks].tables[table].columns.keys())


def gold_frame(spark, cfg, table):
    """El DataFrame de Gold que va a una tabla de Cassandra, con su filtro si lo tiene."""
    gold_name, where = SERVING_TABLES[table]
    df = spark.read.parquet(lake.zone_path(cfg, "gold", gold_name))
    return df.where(where) if where else df


def read_table(spark, cfg, table):
    return (spark.read.format("org.apache.spark.sql.cassandra")
            .options(keyspace=cfg.get("serving", "keyspace"), table=table).load())


def load_table(spark, cfg, session, table, df=None):
    """Carga un mart en su tabla de Cassandra y devuelve (filas en Gold, filas en Cassandra).
    Se mandan solo las columnas que tiene la tabla; `df` permite cargar un subconjunto (recarga interrumpida)."""
    source = gold_frame(spark, cfg, table)
    cols = table_columns(session, cfg, table)
    if df is None:   # carga completa: la tabla queda igual a Gold (ver SERVING_TABLES)
        session.execute(f"TRUNCATE {table}", timeout=TRUNCATE_TIMEOUT_S)
    (((df if df is not None else source).select(*cols))
        .write.format("org.apache.spark.sql.cassandra")
        .options(keyspace=cfg.get("serving", "keyspace"), table=table)
        .mode("append")           # append = upsert por clave primaria en Cassandra
        .save())
    return source.count(), read_table(spark, cfg, table).count()


# ------------------------------------------------------------------------------------------- consultas

def _plain(row):
    """Fila del driver -> dict con fechas en texto ISO (cassandra.util.Date no se serializa a JSON)."""
    out = {}
    for k, v in row._asdict().items():
        out[k] = str(v) if type(v).__name__ in ("Date", "date") else v
    return out


def _run(session, cql, params):
    return [_plain(r) for r in session.execute(session.prepare(cql), params)]


CQL = {
    "P1": ("SELECT org_id, usage_date, service, daily_cost_usd, negative_cost_usd, requests, event_count "
           "FROM org_daily_usage_by_service WHERE org_id = ? AND usage_date >= ? AND usage_date <= ?"),
    "P2": ("SELECT rank, service, cost_usd_14d, days_with_usage, window_start, window_end "
           "FROM top_services_by_org_14d WHERE org_id = ? AND as_of_date = ? LIMIT ?"),
    "P3": ("SELECT ticket_date, tickets, sla_breached, sla_breach_rate, open_tickets, csat_avg "
           "FROM tickets_by_severity_date WHERE severity = ? AND ticket_date >= ? AND ticket_date <= ?"),
    "P4": ("SELECT month, currency, fx_rate_applied, subtotal_usd, credits_usd, taxes_usd, revenue_usd, credit_notes "
           "FROM revenue_by_org_month WHERE org_id = ? AND month >= ? AND month <= ?"),
    "P5": ("SELECT usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens, genai_events "
           "FROM genai_tokens_by_org_date WHERE org_id = ? AND usage_date >= ? AND usage_date <= ?"),
    "ANOM": ("SELECT usage_date, service, daily_cost_usd, median_cost, times_median, anomaly_score "
             "FROM cost_anomalies_by_org WHERE org_id = ? AND usage_date >= ?"),
}


def query_p1(session, org_id, start, end):
    """P1: costos y requests diarios por servicio de una organización en [start, end]."""
    return _run(session, CQL["P1"], (org_id, start, end))


def query_p2(session, org_id, as_of, top_n=3):
    """P2: los top_n servicios con más costo en los 14 días hasta as_of. El ranking viene de Gold (C10)."""
    return _run(session, CQL["P2"], (org_id, as_of, top_n))


def query_p2_from_daily(session, org_id, as_of, days=14):
    """P2 como en la entrega 2 (suma y orden en el cliente). Queda solo para comparar contra el ranking precalculado:
    mismo resultado, pero lee days * servicios filas y repite el cálculo en cada consulta."""
    from collections import defaultdict
    start = as_of - timedelta(days=days - 1)
    rows = list(session.execute(session.prepare(
        "SELECT service, daily_cost_usd FROM org_daily_usage_by_service "
        "WHERE org_id = ? AND usage_date >= ? AND usage_date <= ?"), (org_id, start, as_of)))
    totals = defaultdict(float)
    for r in rows:
        totals[r.service] += r.daily_cost_usd or 0.0
    ranking = sorted(totals.items(), key=lambda kv: (-kv[1], kv[0]))
    return {"filas_leidas": len(rows), "ranking": [{"rank": i + 1, "service": s, "cost_usd_14d": round(c, 6)}
                                                   for i, (s, c) in enumerate(ranking)]}


def query_p3(session, severity, as_of, days=30):
    """P3: tickets de una severidad y tasa de SLA breach por día en los `days` días hasta as_of."""
    return _run(session, CQL["P3"], (severity, as_of - timedelta(days=days - 1), as_of))


def query_p4(session, org_id, start_month, end_month):
    """P4: revenue mensual de una organización en USD, con créditos, impuestos y la tasa aplicada."""
    return _run(session, CQL["P4"], (org_id, start_month, end_month))


def query_p5(session, org_id, start, end):
    """P5: tokens GenAI y costo estimado por día de una organización."""
    return _run(session, CQL["P5"], (org_id, start, end))


def query_anomalies(session, org_id, since):
    """Anomalías de costo de una organización desde una fecha (complementa P1)."""
    return _run(session, CQL["ANOM"], (org_id, since))


# ------------------------------------------------------------------------------------------- etapa

def as_date(value):
    return value if isinstance(value, date) else date.fromisoformat(str(value))


def default_params(cfg, org_id, p1_range, p4_org=None, p5_org=None):
    """Parámetros de P1 a P5. Las ventanas de "últimos N días" se calculan contra as_of_date (sección 1)."""
    as_of = as_date(cfg.get("analytics", "as_of_date"))
    month_end = as_of.replace(day=1)
    months_back = month_end.year * 12 + month_end.month - 1 - 2                  # los 3 meses hasta as_of
    month_start = date(months_back // 12, months_back % 12 + 1, 1)
    return {"org_id": org_id, "p1_range": tuple(as_date(d) for d in p1_range), "as_of": as_of,
            "top_n": int(cfg.get("serving", "top_n", 3)), "severity": cfg.get("serving", "p3_severity", "critical"),
            "p4_org": p4_org or org_id, "p4_months": (month_start, month_end),
            "p5_org": p5_org or org_id, "p5_range": (as_of - timedelta(days=13), as_of)}


def run_queries(session, params):
    p = params
    return {"P1": query_p1(session, p["org_id"], *p["p1_range"]),
            "P2": query_p2(session, p["org_id"], p["as_of"], p["top_n"]),
            "P3": query_p3(session, p["severity"], p["as_of"]),
            "P4": query_p4(session, p["p4_org"], *p["p4_months"]),
            "P5": query_p5(session, p["p5_org"], *p["p5_range"]),
            "ANOM": query_anomalies(session, p["org_id"], p["as_of"] - timedelta(days=29))}


def run_serving(spark, cfg, run_log, params):
    """Esquema, carga de las 7 tablas, control Gold = Cassandra y consultas P1 a P5."""
    attempts = []
    with run_log.stage("serving.cassandra") as st:
        st["target"] = serving_target()
        st["connect_failed_attempts"] = attempts
        cluster, session = cql_session(cfg, attempts_log=attempts)
        try:
            st["cql_statements"] = run_cql_file(session, REPO_ROOT / "cql" / "01_schema.cql")
            loads = []
            for table in SERVING_TABLES:
                gold_rows, served_rows = load_table(spark, cfg, session, table)
                loads.append({"tabla": table, "gold": gold_rows, "cassandra": served_rows,
                              "iguales": gold_rows == served_rows})
            results = run_queries(session, params)
            st.update({"rows_read": sum(r["gold"] for r in loads), "rows_written": sum(r["cassandra"] for r in loads),
                       "loads": loads, "all_equal": all(r["iguales"] for r in loads),
                       **{f"{q}_rows": len(rows) for q, rows in results.items()}})
        finally:
            cluster.shutdown()
    return {"stage": st, "loads": loads, "results": results, "params": params}
