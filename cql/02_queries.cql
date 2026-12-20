-- Consultas obligatorias de la entrega final (consigna 7.4) sobre el keyspace `cpa` (D25, D27, D31).
-- Valores de ejemplo: org_53lc58dr es la organización con más costo de la muestra y org_pbhsahxt la que más tokens
-- GenAI usa; as_of_date = 2025-08-31 (analytics.as_of_date en config/config.example.yaml).
-- Todas leen una sola partición, sin ALLOW FILTERING, y devuelven la respuesta tal cual: el cliente no suma, no filtra
-- ni ordena (C10, C11). Consistencia: LOCAL_QUORUM (la de AstraDB por defecto).
-- src/cpa/serving.py ejecuta estas mismas consultas como sentencias preparadas; acá están con valores fijos para pegarlas
-- en la consola CQL del portal de AstraDB (o en cqlsh contra el Cassandra local, D32).

-- P1. Costos y requests diarios por organización y servicio en un rango de fechas.
-- Partición org_id; el rango de fechas es un corte de la clustering key (usage_date DESC).
SELECT org_id, usage_date, service, daily_cost_usd, negative_cost_usd, requests, event_count
FROM cpa.org_daily_usage_by_service
WHERE org_id = 'org_53lc58dr'
  AND usage_date >= '2025-08-01' AND usage_date <= '2025-08-14';

-- P2. Top-N servicios por costo acumulado en los últimos 14 días para una organización.
-- El ranking lo calcula Spark (gold/top_services_by_org_14d). La partición es (organización, fecha de corte) y las
-- filas vienen ordenadas por rank: LIMIT N devuelve el top-N. Ventana: 2025-08-18 a 2025-08-31, ambos incluidos.
SELECT rank, service, cost_usd_14d, days_with_usage, window_start, window_end
FROM cpa.top_services_by_org_14d
WHERE org_id = 'org_53lc58dr' AND as_of_date = '2025-08-31'
LIMIT 3;

-- P3. Evolución de tickets críticos y tasa de SLA breach por día durante los últimos 30 días (global, A5).
-- Partición severity; el calendario está completo (un día sin tickets críticos devuelve 0 y tasa nula).
SELECT ticket_date, tickets, sla_breached, sla_breach_rate, open_tickets, csat_avg
FROM cpa.tickets_by_severity_date
WHERE severity = 'critical'
  AND ticket_date >= '2025-08-02' AND ticket_date <= '2025-08-31';

-- P4. Revenue mensual con créditos e impuestos aplicados, normalizado a USD (los 3 meses hasta as_of_date).
SELECT month, currency, fx_rate_applied, subtotal_usd, credits_usd, taxes_usd, revenue_usd, credit_notes
FROM cpa.revenue_by_org_month
WHERE org_id = 'org_53lc58dr'
  AND month >= '2025-06-01' AND month <= '2025-08-01';

-- P5. Tokens GenAI y costo estimado por día (últimos 14 días). genai_tokens es nulo antes de schema_version 2.
SELECT usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens, genai_events
FROM cpa.genai_tokens_by_org_date
WHERE org_id = 'org_pbhsahxt'
  AND usage_date >= '2025-08-18' AND usage_date <= '2025-08-31';

-- Complemento FinOps: anomalías de costo de una organización en los últimos 30 días (solo las marcadas).
SELECT usage_date, service, daily_cost_usd, median_cost, times_median, anomaly_score
FROM cpa.cost_anomalies_by_org
WHERE org_id = 'org_53lc58dr' AND usage_date >= '2025-08-02';
