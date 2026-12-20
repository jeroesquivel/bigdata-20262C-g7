# Backlog hacia la entrega final

Primer corte el 14/11/2026, cerrado el 20/12/2026 con la entrega final (v3.0). Los cambios por el feedback de la entrega 2 están en [`plan_correcciones.md`](plan_correcciones.md) (C10 a C14).

Prioridades: **obligatorio** (lo pide la consigna para la final), **deseable** (mejora la solución si sobra tiempo) y **fuera de alcance** (descartado con justificación en `DECISIONS.md`). El feedback de la entrega 2 subió B10 de deseable a obligatorio.

| # | Prioridad | Ítem | Viene de | Responsable | Estado en la final |
|---|---|---|---|---|---|
| B1 | Obligatorio | Silver de `billing_monthly` con las reglas R8 a R12 | Consigna 7.2 y 7.3; diseño 6.5; A3, A6 | Pedro Salinas | Hecho: `silver/billing` ([`silver_batch.py`](../src/cpa/silver_batch.py)) |
| B2 | Obligatorio | Silver de `support_tickets`, `nps_surveys` y `marketing_touches`, con R10, R13 y R14 | Consigna 7.2 y 7.3 | Pedro Salinas | Hecho: `silver/tickets`, `silver/nps`, `silver/marketing_touches` |
| B3 | Obligatorio | Reglas de `dim_org`: R10 y R15 | Diseño 6.5; A7 | Pedro Salinas | Hecho (25 `enterprise_flag_mismatch`, 1 NPS fuera de rango) |
| B4 | Obligatorio | Marts `revenue_by_org_month`, `tickets_by_org_date`, `tickets_by_severity_date` y `genai_tokens_by_org_date` | Consigna 7.3; diseño 6.1 | Pedro Salinas | Hecho ([`gold.py`](../src/cpa/gold.py)) |
| B5 | Obligatorio | Tablas de Cassandra y consultas P3, P4 y P5, con su justificación query-first y la matriz consulta-tabla | Consigna 7.4; diseño 4.3; A5 | Jerónimo Esquivel | Hecho: D27, [`cql/`](../cql/), [`arquitectura_final.md`](arquitectura_final.md). Las capturas del portal de AstraDB se toman con la corrida en Colab |
| B6 | Obligatorio | Publicar las anomalías en Cassandra, fijar el umbral y documentar las limitaciones del método | D11, D24; consigna 7.2 | Pedro Salinas | Hecho: `cost_anomalies_by_org`, D26 |
| B7 | Obligatorio | Linaje, observabilidad y seguridad completos: `users` en Silver sin email, retención aplicada, gobierno por cada tabla nueva | Consigna 7.2 y 7.6; `gobierno.md` | Jerónimo Esquivel | Hecho: [`gobierno.md`](gobierno.md) v3, D30, [`apply_retention.py`](../scripts/apply_retention.py) |
| B8 | Obligatorio | Presentación ejecutiva y video explicativo | Consigna 7.5 | Los tres | Presentación hecha ([`presentacion_final.pdf`](presentacion_final.pdf)); el video lo graba el equipo y el link va en el README |
| B9 | Obligatorio | Tags `v1.0-entrega1` y `v3.0-final` y cierre de las correcciones pendientes | `plan_correcciones.md` (C5) | Jerónimo Esquivel | `v1.0-entrega1` y `v2.0-entrega2` existen; `v3.0-final` se crea sobre el commit entregado, después del merge a `main` |
| B10 | Obligatorio (era deseable) | Tabla precalculada para el top-N de P2, en lugar de ordenar en el cliente | A4; feedback de la entrega 2 | Jerónimo Esquivel | Hecho: `top_services_by_org_14d` (C10, D31) |
| B11 | Deseable | Recalcular en Silver y Gold solo las fechas afectadas por cada carga, según el run log | D7; diseño 7.3 | Agustín Ronda | No se hizo: con la muestra recalcular todo tarda segundos. Queda como el primer paso para escalar (limitaciones del README) |
| B12 | Deseable | Script de retención por zona y `StreamingQueryListener` para las métricas del stream | Diseño 6.3; clase de streaming | Agustín Ronda | Retención hecha (pasó a obligatorio con B7). El listener no: las mismas métricas salen de `recentProgress` en cada corrida |
| B13 | Deseable | Parsear `tags_json` en `dim_resource` y marcar los recursos con `pii:true` | Diccionario de datos | Pedro Salinas | Hecho: `tags` y `has_pii_tag` (85 recursos) |
| B14 | Fuera de alcance | Kafka, Delta Lake o Iceberg, un orquestador (Airflow), un clúster administrado, SCD tipo 2, modelos como Isolation Forest o Prophet | D1 a D4, D10 a D12 | | Sigue fuera de alcance |

## Próximos pasos (después del MVP)

1. Recálculo incremental por fecha (B11) y mes en la clave de partición de las tablas por organización, para escalar.
2. Sal secreta en el hash del email (D30).
3. Marts de NPS y marketing (Silver ya está conformado).
4. Etiquetar incidentes reales para calibrar el umbral de anomalías con precisión y recall, y sumar estacionalidad semanal.
5. Orquestador y clúster cuando el volumen lo justifique.
