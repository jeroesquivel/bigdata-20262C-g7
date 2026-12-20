# Muestras de quarantine (lote de prueba, D23), corrida 20261220T134543Z

Generadas con `tests/fixtures/config_fixture.yaml` sobre `tests/fixtures/landing/`, no con los datos reales (que no tienen errores bloqueantes).

## Conteos

| etapa | leidas | escritas | quarantine | duplicadas |
|---|---|---|---|---|
| bronze_batch.customers_orgs | 4 | 3 | 1 | 0 |
| bronze_batch.resources | 2 | 2 | 0 | 0 |
| bronze_batch.billing_monthly | 6 | 6 | 0 | 0 |
| bronze_batch.support_tickets | 6 | 6 | 0 | 0 |
| bronze_batch.users | 3 | 3 | 0 | 0 |
| bronze_stream | 14 | 12 | 1 | 1 |
| silver.usage_events | 12 | 6 | 6 | 0 |
| silver_batch.billing | 6 | 3 | 3 | 0 |
| silver_batch.tickets | 6 | 5 | 1 | 0 |
| silver_batch.dim_user | 3 | 2 | 1 | 0 |

## Quarantine de Silver: eventos (R1, R3, R4, R6)

| event_id | org_id | resource_id | metric | timestamp | dq_errors | source_file |
|---|---|---|---|---|---|---|
|  | org_fx1 | res_fx1 | requests | 2025-08-01 10:00 | R1_missing_event_id | usage_events_stream/events_fx_0001.jsonl |
| fx_future | org_fx1 | res_fx1 | requests | 2099-01-01 00:00 | R3_future_timestamp | usage_events_stream/events_fx_0001.jsonl |
| fx_no_timestamp | org_fx1 | res_fx1 | requests |  | R3_invalid_timestamp | usage_events_stream/events_fx_0001.jsonl |
| fx_orphan_org | org_missing | res_fx1 | requests | 2025-08-01 10:00 | R4_orphan_org_id | usage_events_stream/events_fx_0001.jsonl |
| fx_orphan_res | org_fx1 | res_missing | requests | 2025-08-01 10:00 | R4_orphan_resource_id | usage_events_stream/events_fx_0001.jsonl |
| fx_unknown_metric | org_fx1 | res_fx1 | gpu_hours | 2025-08-01 10:00 | R6_unknown_metric_unit | usage_events_stream/events_fx_0001.jsonl |

## Quarantine de Bronze: registros ilegibles

| source_file | raw_record | dq_errors |
|---|---|---|
| usage_events_stream/events_fx_0001.jsonl | {"event_id": "fx_cut", "timestamp": "2025-08-01T10: | parse_error |
| customers_orgs.csv | org_fx3,Fixture Tres,Retail,us-east,free,False,no-es-una-fecha,rep_c,l | parse_error |

## Quarantine de Silver: facturación (R4, R8)

| invoice_id | org_id | currency | exchange_rate_to_usd | dq_errors | source_file |
|---|---|---|---|---|---|
| inv_fx_brl | org_fx2 | BRL | 0.2 | R8_unknown_currency | billing_monthly.csv |
| inv_fx_orphan | org_missing | USD | 1.0 | R4_orphan_org_id | billing_monthly.csv |
| inv_fx_norate | org_fx2 | EUR |  | R8_invalid_exchange_rate | billing_monthly.csv |

## Quarantine de Silver: tickets (R4)

| ticket_id | org_id | dq_errors | source_file |
|---|---|---|---|
| tk_fx_orphan | org_missing | R4_orphan_org_id | support_tickets.csv |

## Quarantine de Silver: usuarios (R4, sin email)

| user_id | org_id | dq_errors | source_file |
|---|---|---|---|
| u_fx3 | org_missing | R4_orphan_org_id | users.csv |

## Reporte por regla: eventos

| regla | tipo | accion | casos |
|---|---|---|---|
| R1_missing_event_id | bloqueante | quarantine | 1 |
| R3_invalid_timestamp | bloqueante | quarantine | 1 |
| R3_future_timestamp | bloqueante | quarantine | 1 |
| R4_orphan_org_id | bloqueante | quarantine | 1 |
| R4_orphan_resource_id | bloqueante | quarantine | 1 |
| R6_unknown_metric_unit | bloqueante | quarantine | 1 |
| R2_duplicate_event_id | deduplicación | se conserva una copia | 0 |
| R5_is_negative_cost | flag | flag; va aparte en Gold | 1 |
| R6_unit_imputed | flag | se completa desde metric | 1 |
| R7_value_cast_failed | flag | value_num nulo | 1 |
| R13_is_before_resource_created | flag | flag | 1 |

## Reporte por regla: Silver batch

| tabla | regla | tipo | casos |
|---|---|---|---|
| billing | R4_orphan_org_id | bloqueante | 1 |
| billing | R8_unknown_currency | bloqueante | 1 |
| billing | R8_invalid_exchange_rate | bloqueante | 1 |
| billing | fx_suspect | flag | 1 |
| billing | credits_imputed | flag | 1 |
| billing | is_credit_note | flag | 1 |
| billing | credits_exceed_subtotal | flag | 1 |
| tickets | R4_orphan_org_id | bloqueante | 1 |
| tickets | is_open | flag | 1 |
| tickets | csat_out_of_range | flag | 1 |
| tickets | is_before_org_signup | flag | 1 |
| tickets | csat_on_open_ticket | flag | 1 |
| dim_user | R4_orphan_org_id | bloqueante | 1 |
| dim_user | is_login_before_created | flag | 1 |
