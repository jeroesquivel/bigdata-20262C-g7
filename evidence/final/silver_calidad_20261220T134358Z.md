# Silver de eventos y dimensiones, corrida 20261220T134358Z

## Conservación

| rows_read | rows_written | rows_rejected | rows_duplicated | conserva |
|---|---|---|---|---|
| 43200 | 43200 | 0 | 0 | True |

## Reporte por regla (usage_events)

| regla | tipo | accion | casos |
|---|---|---|---|
| R1_missing_event_id | bloqueante | quarantine | 0 |
| R3_invalid_timestamp | bloqueante | quarantine | 0 |
| R3_future_timestamp | bloqueante | quarantine | 0 |
| R4_orphan_org_id | bloqueante | quarantine | 0 |
| R4_orphan_resource_id | bloqueante | quarantine | 0 |
| R6_unknown_metric_unit | bloqueante | quarantine | 0 |
| R2_duplicate_event_id | deduplicación | se conserva una copia | 0 |
| R5_is_negative_cost | flag | flag; va aparte en Gold | 211 |
| R6_unit_imputed | flag | se completa desde metric | 2038 |
| R7_value_cast_failed | flag | value_num nulo | 0 |
| R13_is_before_resource_created | flag | flag | 7371 |

## Dimensiones

| tabla | filas | nps_out_of_range | enterprise_flag_mismatch |
|---|---|---|---|
| dim_org | 80 | 1 | 25 |

| tabla | filas | has_pii_tag |
|---|---|---|
| dim_resource | 400 | 85 |

## Silver usage_events

60 particiones por event_date, 60 archivos, 2897088 bytes en `datalake/silver/usage_events`.
