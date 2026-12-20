# Diccionario de datos v3 (Landing, Bronze, Silver, Gold y Cassandra/AstraDB)

Cubre las fuentes de Landing y cómo se tipan en Bronze (v1, entrega 1), y todas las tablas de Silver, Gold, quarantine y Cassandra/AstraDB de la entrega final (v3.0, [desde acá](#silver)). Los conteos de Silver y Gold son los de la corrida de `evidence/final/`.

Los números salen de `notebooks/00_exploracion.ipynb` (y de `evidence/entrega1/perfil_landing.json`). Los chequeos entre fuentes están en las secciones 2.3 y 3.1 del notebook. Las reglas R1 a R15 se describen en la sección 6.5 del documento de diseño. PII indica un dato personal o sensible.

Todas las tablas de Bronze agregan tres columnas técnicas: `ingest_ts` (timestamp de la corrida o del micro-lote), `source_file` (string, ruta relativa a Landing, por ejemplo `customers_orgs.csv`) e `ingest_date` (date, usada como partición). Bronze de eventos agrega además `dedupe_key` (string: el `event_id` o un hash del archivo y del registro si falta) y `batch_id` (int, partición).

## `customers_orgs` (80 filas, PK `org_id`)

| Columna | Tipo Bronze | Descripción | Nulos | Observaciones |
|---|---|---|---:|---|
| org_id | string | Identificador de la organización (tenant) | 0 | PK; clave de join con todas las fuentes |
| org_name | string | Nombre comercial | 0 | |
| industry | string | Industria | 0 | 10 valores |
| hq_region | string | Región de la sede central | 0 | 7 regiones |
| plan_tier | string | Plan contratado | 0 | free, standard, pro, enterprise. Fuente de verdad del segmento enterprise (R15, A7) |
| is_enterprise | boolean | Cliente enterprise | 0 | Llega como `True`/`False`. Contradice `plan_tier` en 25 orgs (9 `enterprise` con `False`; 16 con `True` y plan standard 8, pro 6, free 2); en Silver se recalcula desde `plan_tier` con el flag `enterprise_flag_mismatch` (R15) |
| signup_date | date | Fecha de alta | 0 | Del 2025-05-04 al 2025-07-02. 209 tickets tienen `created_at` anterior (R13) |
| sales_rep | string | Ejecutivo comercial | 0 | 5 valores |
| lifecycle_stage | string | Etapa del ciclo de vida | 0 | lead, prospect, active, at_risk, churned |
| marketing_source | string | Canal de adquisición | 0 | |
| nps_score | double | NPS de la organización (de -100 a 100) | 11 | Un valor fuera de rango (101), que pasa a `null` con flag (R10) |

## `users` (800 filas, PK `user_id`)

| Columna | Tipo Bronze | Descripción | Nulos | Observaciones |
|---|---|---|---:|---|
| user_id | string | Identificador del usuario | 0 | PK |
| org_id | string | Organización | 0 | FK a customers_orgs |
| email | string | Email del usuario | 0 | PII: no pasa a Gold ni a serving |
| role | string | Rol | 0 | 6 valores |
| active | boolean | Usuario activo | 0 | |
| created_at | date | Fecha de alta | 0 | |
| last_login | date | Último acceso | 139 | `null` = nunca ingresó o sin dato. 232 son anteriores a `created_at` y se marcan con `is_login_before_created` (R13) |

## `resources` (400 filas, PK `resource_id`)

| Columna | Tipo Bronze | Descripción | Nulos | Observaciones |
|---|---|---|---:|---|
| resource_id | string | Identificador del recurso cloud | 0 | PK; FK desde los eventos |
| org_id | string | Organización propietaria | 0 | FK a customers_orgs |
| service | string | Servicio | 0 | compute, storage, database, networking, analytics, genai |
| region | string | Región | 0 | 7 regiones; coincide siempre con la de sus eventos |
| created_at | date | Fecha de creación | 0 | 7.371 eventos (17 %) tienen un `timestamp` anterior; se marcan con `is_before_resource_created` (R13) |
| state | string | Estado | 0 | running, stopped, terminated. Estado actual (snapshot): 4.167 eventos son de recursos hoy `terminated`, lo que es válido |
| tags_json | string | Etiquetas (arreglo JSON serializado) | 83 | Algunas incluyen `pii:true` (dato sensible). Se parsea en Silver |

## `support_tickets` (1.000 filas, PK `ticket_id`)

| Columna | Tipo Bronze | Descripción | Nulos | Observaciones |
|---|---|---|---:|---|
| ticket_id | string | Identificador del ticket | 0 | PK |
| org_id | string | Organización | 0 | FK a customers_orgs |
| category | string | Categoría | 0 | 6 valores |
| severity | string | Severidad | 0 | low 412, medium 328, high 204, critical 56 |
| created_at | date | Fecha de apertura | 0 | Del 2025-05-09 al 2025-08-31. 209 son anteriores al `signup_date` de la organización y se marcan con `is_before_org_signup` (R13) |
| resolved_at | date | Fecha de resolución | 240 | `null` = ticket abierto (estado válido) |
| csat | double | Satisfacción del cliente (escala supuesta de 1 a 5) | 254 | 40 fuera de rango (0, 6 y 7), que pasan a `null` con flag (R10). 172 de los 240 tickets abiertos tienen CSAT aunque se mide al cerrar: se marcan con `csat_on_open_ticket` y no entran en el promedio (R14) |
| sla_breached | boolean | Se incumplió el SLA | 0 | 25 tickets abiertos con `True` (válido: el SLA ya venció) |

## `marketing_touches` (1.500 filas, PK `touch_id`)

| Columna | Tipo Bronze | Descripción | Nulos | Observaciones |
|---|---|---|---:|---|
| touch_id | string | Identificador de la interacción | 0 | PK |
| org_id | string | Organización | 0 | FK a customers_orgs |
| campaign | string | Campaña | 0 | 6 valores |
| channel | string | Canal | 0 | ads, email, in_app, event |
| timestamp | date | Fecha de la interacción | 0 | Solo fecha (sin hora) |
| clicked | boolean | Hizo click | 0 | |
| converted | boolean | Convirtió | 0 | Fuente fuera de los marts obligatorios |

## `nps_surveys` (92 filas, PK (`org_id`, `survey_date`))

| Columna | Tipo Bronze | Descripción | Nulos | Observaciones |
|---|---|---|---:|---|
| org_id | string | Organización | 0 | FK a customers_orgs; 60 organizaciones |
| survey_date | date | Fecha de la encuesta | 0 | Del 2025-05-24 al 2025-08-31 |
| nps_score | double | NPS (de -100 a 100) | 19 | Sin valores fuera de rango |
| comment | string | Comentario categórico | 10 | 6 valores |

## `billing_monthly` (240 filas, PK `invoice_id` (única también por `org_id`, `month`))

| Columna | Tipo Bronze | Descripción | Nulos | Observaciones |
|---|---|---|---:|---|
| invoice_id | string | Identificador de la factura | 0 | PK |
| org_id | string | Organización | 0 | FK a customers_orgs |
| month | date | Mes facturado (primer día) | 0 | 2025-06-01, 2025-07-01, 2025-08-01 |
| subtotal | double | Importe antes de impuestos, en moneda original | 0 | 13 negativos (el menor, -1.671,83; 10 en USD, 2 en ARS y 1 en EUR). Se tratan como nota de crédito con el flag `is_credit_note` (R11, A6) |
| credits | double | Créditos o ajustes (positivos, se restan) | 137 | `null` pasa a 0 en Silver. 9 facturas tienen `credits` mayor que el subtotal, todas notas de crédito; se marcan con `credits_exceed_subtotal` (R12) |
| taxes | double | Impuestos, en moneda original | 0 | Siempre 21 % del valor absoluto de `subtotal`, así que en las 13 notas de crédito llega positivo; en Silver toma el signo del subtotal (R11) |
| currency | string | Moneda | 0 | USD 160, ARS 51, EUR 29 |
| exchange_rate_to_usd | double | Tasa de conversión a USD | 0 | Las facturas USD tienen tasa distinta de 1 (entre 0,855 y 1,118) y se marcan con `fx_suspect` (A3) |

## `usage_events` (de `usage_events_stream/*.jsonl`) (43.200 filas, PK `event_id`)

| Columna | Tipo Bronze | Descripción | Nulos | Observaciones |
|---|---|---|---:|---|
| event_id | string | Identificador del evento | 0 | PK; 0 duplicados en la muestra |
| timestamp | timestamp (UTC) | Momento del evento | 0 | Del 2025-07-03 al 2025-08-31; en Silver se deriva `event_date`. No puede superar `ingest_ts` más 5 minutos (R3). 7.371 (17 %) son anteriores al `created_at` del recurso y se marcan con `is_before_resource_created` (R13) |
| org_id | string | Organización | 0 | FK a customers_orgs; coincide siempre con la org del recurso |
| resource_id | string | Recurso | 0 | FK a resources (`service`, `org_id` y `region` siempre coinciden) |
| service | string | Servicio | 0 | |
| region | string | Región | 0 | Coincide siempre con la del recurso |
| metric | string | Métrica medida | 0 | requests, cpu_hours, storage_gb_hours |
| value | string | Valor de la métrica | 877 | Llega mezclado (1.309 como texto). Se castea a double en Silver (D13) |
| unit | string | Unidad | 2.075 | Se imputa desde `metric` (D15) |
| cost_usd_increment | double | Costo incremental en USD | 0 | 216 negativos; flag `is_negative_cost` si < -0,01 (R5). Base del costo diario para el MAD (`is_cost_anomaly`, D11) |
| schema_version | int | Versión del esquema | 0 | v1: 10.800; v2: 32.400 (desde 2025-07-18) |
| carbon_kg | double | Emisiones estimadas (kg CO₂) | 10.800 | Solo en v2; llega como entero o decimal |
| genai_tokens | long | Tokens GenAI consumidos | 40.068 | Solo en 3.132 eventos `genai` v2 |

## Silver

Silver se recalcula completo desde Bronze en cada corrida. Las columnas técnicas de Bronze (`source_file`, `ingest_ts`, `ingest_date` y, en eventos, `batch_id`) se conservan para el linaje.

### `silver/dim_org` (80 filas, PK `org_id`, sin partición)

Último snapshot de `bronze/customers_orgs`, una fila por `org_id` (SCD tipo 1, D12). Mismas columnas y tipos que Bronze (`org_id`, `org_name`, `industry`, `hq_region`, `plan_tier`, `is_enterprise`, `signup_date`, `sales_rep`, `lifecycle_stage`, `marketing_source`, `nps_score`) más:

| Columna | Tipo | Descripción | Regla |
|---|---|---|---|
| hq_region, plan_tier | string | En minúsculas y sin espacios en los bordes | Normalización |
| is_enterprise | boolean | Recalculado: `plan_tier = 'enterprise'` | R15, D19 |
| enterprise_flag_mismatch | boolean | El `is_enterprise` de la fuente contradecía a `plan_tier`. 25 organizaciones | R15 (flag) |
| nps_score | double | Nulo si estaba fuera de -100 a 100 | R10 |
| nps_out_of_range | boolean | El NPS estaba fuera de rango. 1 organización (101) | R10 (flag) |
| snapshot_date | date | El `ingest_date` del snapshot usado | |

### `silver/dim_resource` (400 filas, PK `resource_id`, sin partición)

Último snapshot de `bronze/resources`, una fila por `resource_id`. Columnas: `resource_id`, `org_id`, `service` y `region` (en minúsculas), `created_at`, `state`, `tags_json` (texto original), `tags` (array<string>, `tags_json` parseado; vacío si no tenía), `has_pii_tag` (boolean, el recurso tiene la etiqueta `pii:true`: 85 recursos) y `snapshot_date`.

### `silver/usage_events` (43.200 filas, PK `event_id`, partición `event_date`)

Eventos de todo Bronze que pasaron las reglas bloqueantes, deduplicados por `event_id` (R2: se conserva la primera ingesta) y enriquecidos con las dimensiones (join broadcast). Un archivo por día.

| Columna | Tipo | Descripción | Regla u origen |
|---|---|---|---|
| event_id | string | Identificador del evento | PK; R1 (no nulo), R2 (único) |
| event_date | date | Fecha UTC del evento (partición) | `to_date(timestamp)` |
| timestamp | timestamp (UTC) | Momento del evento | R3: legible y no posterior a `ingest_ts` + 5 minutos |
| org_id | string | Organización | R4: existe en `dim_org` |
| resource_id | string | Recurso | R4: existe en `dim_resource` |
| service, region, metric | string | Igual que en Bronze | |
| value | string | Valor original, tal como llegó | D13 |
| value_num | double | `value` convertido con `try_cast`; nulo si no es numérico o si `value` era nulo | R7 |
| unit | string | Unidad; completada desde `metric` cuando faltaba y había `value` | R6, D15 |
| cost_usd_increment | double | Costo incremental en USD, sin modificar | R5 marca los negativos |
| schema_version | int | 1 o 2 | |
| carbon_kg | double | Nulo en v1 (no se midió) | D14 |
| genai_tokens | long | Nulo si el evento no lo trae | D14 |
| industry, plan_tier, hq_region | string | Atributos de la organización | Join con `dim_org` |
| resource_created_at | date | Alta del recurso | Join con `dim_resource` |
| resource_state | string | Estado actual del recurso (snapshot) | Join con `dim_resource` |
| is_negative_cost | boolean | `cost_usd_increment < -0,01` (umbral configurable). 211 eventos | R5 (flag) |
| unit_imputed | boolean | `unit` se completó desde `metric`. 2.038 eventos | R6 (flag) |
| value_cast_failed | boolean | `value` no nulo que no se pudo convertir. 0 eventos | R7 (flag) |
| is_before_resource_created | boolean | Evento anterior al alta del recurso. 7.371 eventos | R13 (flag), D18 |
| source_file, ingest_ts, ingest_date, batch_id | | Linaje desde Bronze | |

### Silver batch (entrega final)

Lo arma `src/cpa/silver_batch.py`. Las fuentes incrementales (billing, tickets, NPS, marketing) unen todas las particiones de Bronze y se quedan con la última versión de cada clave; `dim_user` toma el último snapshot (D6). Conservación: Bronze = Silver + quarantine + versiones reemplazadas. Todas conservan `source_file`, `ingest_ts` e `ingest_date`. Un archivo por tabla, sin partición.

#### `silver/billing` (240 filas, PK `invoice_id`)

| Columna | Tipo | Descripción | Regla |
|---|---|---|---|
| invoice_id, org_id | string | Factura y organización | R4: organización inexistente → quarantine |
| month | date | Primer día del mes facturado | |
| currency | string | USD, EUR o ARS, en mayúsculas | R8: otra moneda → quarantine |
| subtotal, credits, taxes | double | Montos en la moneda original. `credits` nulo pasa a 0; `taxes` toma el signo del subtotal en notas de crédito | R11 |
| exchange_rate_to_usd | double | Tasa de la fuente (USD = monto × tasa) | R8: nula o ≤ 0 fuera de USD → quarantine |
| fx_rate_applied | double | Tasa usada: 1 para USD, la de la fuente para el resto | R9, A3 |
| subtotal_usd, credits_usd, taxes_usd | double | Montos × `fx_rate_applied` | |
| revenue_usd | double | `(subtotal − credits + taxes) × fx_rate_applied` | |
| fx_suspect | boolean | Factura en USD con tasa distinta de 1. 160 | R9 (flag) |
| credits_imputed | boolean | `credits` era nulo. 137 | |
| is_credit_note | boolean | Subtotal negativo. 13 | R11, D17 |
| credits_exceed_subtotal | boolean | Créditos positivos mayores que el subtotal. 9 | R12 |

#### `silver/tickets` (1.000 filas, PK `ticket_id`)

| Columna | Tipo | Descripción | Regla |
|---|---|---|---|
| ticket_id, org_id | string | Ticket y organización | R4 → quarantine |
| ticket_date | date | `created_at` (fecha de negocio del ticket) | R1: nula → quarantine (es clave en Gold y Cassandra) |
| category, severity | string | En minúsculas. Severidad: low, medium, high, critical | R1: severidad nula o vacía → quarantine |
| created_at, resolved_at | date | Alta y resolución (nula si está abierto) | |
| resolution_days | int | Días entre alta y resolución | |
| is_open | boolean | Sin `resolved_at`. 240 | |
| csat | double | 1 a 5; nulo si estaba fuera de rango | R10 |
| sla_breached | boolean | SLA vencido. 95 | |
| csat_out_of_range | boolean | CSAT fuera de 1 a 5 (0, 6 o 7). 40 | R10 (flag) |
| is_before_org_signup | boolean | Ticket anterior al alta de la organización. 209 | R13 (flag), D18 |
| csat_on_open_ticket | boolean | La fuente trae CSAT en un ticket abierto. 172 (no entra en el promedio de Gold) | R14, D20 |

#### `silver/dim_user` (800 filas, PK `user_id`)

Sin `email` (dato personal, D30). Columnas: `user_id`, `org_id` (R4), `email_hash` (string, SHA-256 del email en minúsculas y sin espacios: permite unir sin exponerlo), `email_domain` (string), `role` (en minúsculas), `active`, `created_at`, `last_login` e `is_login_before_created` (boolean, R13: 232 usuarios).

#### `silver/nps` (92 filas, PK `(org_id, survey_date)`) y `silver/marketing_touches` (1.500 filas, PK `touch_id`)

`nps`: `org_id`, `survey_date`, `nps_score` (nulo si está fuera de -100 a 100, R10), `comment`, `nps_out_of_range`. `marketing_touches`: `touch_id`, `org_id`, `touch_date` (el `timestamp` de la fuente, que llega solo con fecha), `campaign` y `channel` (en minúsculas), `clicked`, `converted`. Las dos con R4. No alimentan marts todavía: quedan conformadas para análisis (backlog).

### Quarantine

| Tabla | Contenido | Columnas |
|---|---|---|
| `quarantine/<fuente>/ingest_date=D/` | Filas de CSV que no se pudieron leer con el esquema | `raw_record` (línea original), `source_file`, `ingest_ts`, `dq_errors = [parse_error]` |
| `quarantine/usage_events/ingest_date=D/batch_id=N/` | Líneas JSON ilegibles | `raw_record`, `source_file`, `ingest_ts`, `dedupe_key`, `dq_errors = [parse_error]` |
| `quarantine/silver_usage_events/` | Eventos que fallan una regla bloqueante | Todas las columnas de Bronze más `dq_errors`, con los códigos `R1_missing_event_id`, `R3_invalid_timestamp`, `R3_future_timestamp`, `R4_orphan_org_id`, `R4_orphan_resource_id` y `R6_unknown_metric_unit` |
| `quarantine/silver_<tabla>/` (billing, tickets, dim_user, nps, marketing_touches) | Registros de Silver batch que fallan una regla bloqueante | Columnas ya conformadas, como quedarían en Silver (el valor original está en Bronze, con su `source_file`), sin `email` en usuarios, más `dq_errors`: `R1_missing_key` (tickets), `R4_orphan_org_id`, `R8_unknown_currency`, `R8_invalid_exchange_rate` |

Con los datos reales todas quedan vacías; las muestras salen del lote de prueba (D23, `tests/fixtures/`).

## Gold

### `gold/org_daily_usage_by_service` (11.050 filas, PK `(org_id, usage_date, service)`, sin partición)

Mart FinOps. Un archivo. Responde P1 y es la base del ranking de P2 y de las anomalías.

| Columna | Tipo | Descripción |
|---|---|---|
| org_id | string | Organización |
| usage_date | date | Día (`event_date` de Silver) |
| service | string | Servicio |
| daily_cost_usd | double | Suma de `cost_usd_increment` sin los costos menores a -0,01 (R5, A2) |
| negative_cost_usd | double | Suma de los costos menores a -0,01 |
| negative_cost_events | long | Cantidad de eventos con costo menor a -0,01 |
| requests | double | Suma de `value_num` de la métrica `requests` (0 si no hubo) |
| cpu_hours | double | Suma de `value_num` de `cpu_hours` (0 si no hubo) |
| storage_gb_hours | double | Suma de `value_num` de `storage_gb_hours` (0 si no hubo) |
| genai_tokens | long | Suma de `genai_tokens`; nulo si ningún evento del grupo lo midió |
| carbon_kg | double | Suma de `carbon_kg`; nulo si ningún evento del grupo lo midió (días v1) |
| event_count | long | Eventos del grupo |

Control: `daily_cost_usd + negative_cost_usd` suma lo mismo que `cost_usd_increment` en Silver.

### `gold/cost_anomaly_mart` (11.050 filas, PK `(org_id, usage_date, service)`)

Una fila por fila del mart, con el z-score robusto (D11, D24).

| Columna | Tipo | Descripción |
|---|---|---|
| org_id, usage_date, service | | Grano del mart |
| daily_cost_usd | double | Valor evaluado |
| days | long | Días con datos del par organización y servicio |
| median_cost | double | Mediana usada como referencia |
| mad_cost | double | MAD usado como referencia |
| mad_scope | string | `org_service` (la serie del par) o `service` (si el MAD del par es 0); nulo si ambos son 0 |
| anomaly_score | double | `0,6745 · (daily_cost_usd - median_cost) / mad_cost`; nulo si no hay MAD |
| times_median | double | `daily_cost_usd / median_cost`: cuántas veces la mediana es el costo del día (contexto de la alerta) |
| is_cost_anomaly | boolean | `abs(anomaly_score) > threshold`. 130 filas (1,18 %) |
| threshold | double | Umbral usado (3,5, D26) |

### `gold/top_services_by_org_14d` (28.800 filas, PK `(org_id, as_of_date, rank)`)

Ranking precalculado para P2 (C10, D31). Para cada organización (80) y cada día del período (60), los 6 servicios ordenados por costo en los 14 días hasta ese día.

| Columna | Tipo | Descripción |
|---|---|---|
| org_id | string | Organización |
| as_of_date | date | Fecha de corte de la ventana |
| rank | int | Posición, de 1 a 6. Desempate por nombre de servicio |
| service | string | Servicio (están los 6 aunque no tengan costo en la ventana) |
| cost_usd_14d | double | Suma de `daily_cost_usd` entre `window_start` y `window_end` |
| days_with_usage | long | Días de la ventana con uso del servicio |
| window_start, window_end | date | `as_of_date − 13` y `as_of_date` |
| window_complete | boolean | `false` si la ventana empieza antes del primer día con datos (2025-07-03) |

Control: para la última fecha, la suma del ranking es igual a la del mart diario en esos 14 días; cada partición tiene los 6 ranks.

### `gold/revenue_by_org_month` (240 filas, PK `(org_id, month)`)

Revenue mensual en USD (P4). Desde `silver/billing`: `subtotal_usd`, `credits_usd`, `taxes_usd` y `revenue_usd` (sumas, redondeadas a 2 decimales), `currency` (monedas del mes), `fx_rate_applied` (promedio; con la muestra hay una factura por organización y mes), `invoices`, `credit_notes`, `fx_suspect_invoices` y `credits_exceed_subtotal_invoices`. Total: 160.155,79 USD, igual a Silver.

### `gold/tickets_by_org_date` (984 filas, PK `(org_id, ticket_date, severity)`)

| Columna | Tipo | Descripción |
|---|---|---|
| tickets, open_tickets, sla_breached | long | Conteos |
| sla_breach_rate | double | `sla_breached / tickets` |
| csat_sum, csat_n | double, long | Suma y cantidad de CSAT de tickets cerrados con CSAT válido (R14). Se guardan para poder sumar a otro grano |
| csat_avg | double | `csat_sum / csat_n`; nulo si no hay CSAT |

### `gold/tickets_by_severity_date` (460 filas, PK `(severity, ticket_date)`)

Para P3. Las mismas métricas sumadas desde `tickets_by_org_date` (conteos, no promedios de tasas) más `orgs_with_tickets`. El calendario está completo: 4 severidades × 115 días (del 2025-05-09 al 2025-08-31), con 0 tickets y tasa nula los días sin tickets.

### `gold/genai_tokens_by_org_date` (1.131 filas, PK `(org_id, usage_date)`)

Para P5. Solo eventos del servicio `genai` y solo días con alguno.

| Columna | Tipo | Descripción |
|---|---|---|
| genai_tokens | long | Suma de tokens; nulo si ningún evento lo midió (antes del 2025-07-18, v1) |
| genai_cost_usd | double | Costo del día sin los costos menores a -0,01 (igual criterio que `daily_cost_usd`) |
| cost_per_1k_tokens | double | Costo de los eventos que midieron tokens / tokens × 1.000 |
| genai_events, events_with_tokens | long | Eventos del día y cuántos midieron tokens |
| tokens_measured | boolean | Algún evento del día midió tokens (848 días) |

Control: costo y tokens totales iguales a los del servicio `genai` en `org_daily_usage_by_service`.

## Cassandra/AstraDB (keyspace `cpa`)

Esquema en [`cql/01_schema.cql`](../cql/01_schema.cql) y consultas en [`cql/02_queries.cql`](../cql/02_queries.cql). Cada tabla tiene las columnas de su mart de Gold con tipos CQL (`text`, `date`, `int`, `bigint`, `double`, `boolean`); la carga manda solo las columnas que tiene la tabla.

| Tabla | Mart de Gold | Clave primaria | Consulta | Filas |
|---|---|---|---|---:|
| `org_daily_usage_by_service` | igual | `((org_id), usage_date DESC, service)` | P1 | 11.050 |
| `top_services_by_org_14d` | igual | `((org_id, as_of_date), rank ASC)` | P2 | 28.800 |
| `tickets_by_severity_date` | igual | `((severity), ticket_date DESC)` | P3 | 460 |
| `revenue_by_org_month` | igual | `((org_id), month DESC)` | P4 | 240 |
| `genai_tokens_by_org_date` | igual | `((org_id), usage_date DESC)` | P5 | 1.131 |
| `tickets_by_org_date` | igual | `((org_id), ticket_date DESC, severity)` | Soporte por organización | 984 |
| `cost_anomalies_by_org` | `cost_anomaly_mart` filtrado por `is_cost_anomaly` | `((org_id), usage_date DESC, service)` | Anomalías de una organización | 130 |
