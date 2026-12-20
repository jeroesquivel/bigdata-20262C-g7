-- Esquema de serving (D25, D27, D31). Modelado query-first: una tabla por consulta, la partition key es lo que
-- la consulta fija con "=" y la clustering key, lo que recorre por rango o en orden. Cada consulta lee una sola
-- partición, sin ALLOW FILTERING, y devuelve la respuesta tal cual: el cliente no suma, no filtra ni ordena (C10, C11).
-- El keyspace `cpa` se crea desde el portal de AstraDB (no acepta CREATE KEYSPACE por CQL); en Cassandra local,
-- con cql/00_keyspace_local.cql. Se ejecuta con src/cpa/serving.py (cassandra-driver) o en la consola CQL del portal.
-- Las tablas se cargan desde Gold con spark-cassandra-connector (upsert por clave primaria).

-- P1. Costos y requests diarios de una organización por servicio en un rango de fechas.
-- Grano de gold/org_daily_usage_by_service. Partición org_id: como mucho 360 filas (60 días x 6 servicios).
CREATE TABLE IF NOT EXISTS cpa.org_daily_usage_by_service (
    org_id               text,
    usage_date           date,
    service              text,
    daily_cost_usd       double,   -- costo del día sin los costos menores a -0,01 (R5)
    negative_cost_usd    double,   -- suma de los costos menores a -0,01
    negative_cost_events bigint,
    requests             double,
    cpu_hours            double,
    storage_gb_hours     double,
    genai_tokens         bigint,   -- nulo si ningún evento del día lo midió (v1)
    carbon_kg            double,   -- nulo si ningún evento del día lo midió (v1)
    event_count          bigint,
    PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);

-- P2. Top-N de servicios por costo en los 14 días hasta una fecha, para una organización (C10, D31).
-- La partición es exactamente la pregunta (organización y fecha de corte) y las filas vienen ordenadas por rank:
-- la consulta es "WHERE org_id = ? AND as_of_date = ? LIMIT N". Spark calcula el ranking una vez por corrida.
-- Cada partición tiene una fila por servicio (6), también los que no tuvieron costo.
CREATE TABLE IF NOT EXISTS cpa.top_services_by_org_14d (
    org_id           text,
    as_of_date       date,
    rank             int,
    service          text,
    cost_usd_14d     double,
    days_with_usage  bigint,
    window_start     date,
    window_end       date,
    window_complete  boolean,      -- false si la ventana empieza antes del primer día con datos
    PRIMARY KEY ((org_id, as_of_date), rank)
) WITH CLUSTERING ORDER BY (rank ASC);

-- P3. Evolución diaria de los tickets de una severidad y su tasa de SLA breach (A5: global, no por organización).
-- Partición severity (4 particiones de 115 días). El calendario está completo: un día sin tickets tiene 0.
CREATE TABLE IF NOT EXISTS cpa.tickets_by_severity_date (
    severity           text,
    ticket_date        date,
    tickets            bigint,
    open_tickets       bigint,
    sla_breached       bigint,
    sla_breach_rate    double,     -- sla_breached / tickets; nulo si no hubo tickets
    csat_sum           double,
    csat_n             bigint,
    csat_avg           double,     -- solo tickets cerrados con CSAT válido (R14)
    orgs_with_tickets  bigint,
    PRIMARY KEY ((severity), ticket_date)
) WITH CLUSTERING ORDER BY (ticket_date DESC);

-- P4. Revenue mensual de una organización normalizado a USD, con créditos, impuestos y la tasa aplicada.
CREATE TABLE IF NOT EXISTS cpa.revenue_by_org_month (
    org_id                             text,
    month                              date,     -- primer día del mes
    currency                           text,
    fx_rate_applied                    double,   -- 1 para USD (R9)
    subtotal_usd                       double,
    credits_usd                        double,
    taxes_usd                          double,   -- con el signo del subtotal en notas de crédito (R11)
    revenue_usd                        double,   -- subtotal - créditos + impuestos, en USD
    invoices                           bigint,
    credit_notes                       bigint,
    fx_suspect_invoices                bigint,
    credits_exceed_subtotal_invoices   bigint,
    PRIMARY KEY ((org_id), month)
) WITH CLUSTERING ORDER BY (month DESC);

-- P5. Tokens GenAI y costo estimado por día de una organización (solo días con eventos genai).
CREATE TABLE IF NOT EXISTS cpa.genai_tokens_by_org_date (
    org_id               text,
    usage_date           date,
    genai_tokens         bigint,   -- nulo antes de schema_version 2 (D14)
    genai_cost_usd       double,
    cost_per_1k_tokens   double,
    genai_events         bigint,
    events_with_tokens   bigint,
    tokens_measured      boolean,
    PRIMARY KEY ((org_id), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);

-- Soporte por organización (mart de referencia tickets_by_org_date): tickets, SLA y CSAT por día y severidad.
CREATE TABLE IF NOT EXISTS cpa.tickets_by_org_date (
    org_id           text,
    ticket_date      date,
    severity         text,
    tickets          bigint,
    open_tickets     bigint,
    sla_breached     bigint,
    sla_breach_rate  double,
    csat_sum         double,
    csat_n           bigint,
    csat_avg         double,
    PRIMARY KEY ((org_id), ticket_date, severity)
) WITH CLUSTERING ORDER BY (ticket_date DESC, severity ASC);

-- Anomalías de costo de una organización (complementa P1 para FinOps). Solo las filas marcadas (C11), así el
-- cliente no filtra. Como todas las tablas, una carga completa la vacía antes, porque depende del umbral (D26).
CREATE TABLE IF NOT EXISTS cpa.cost_anomalies_by_org (
    org_id           text,
    usage_date       date,
    service          text,
    daily_cost_usd   double,
    median_cost      double,
    mad_cost         double,
    anomaly_score    double,
    times_median     double,
    mad_scope        text,
    threshold        double,
    days             bigint,
    PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);
