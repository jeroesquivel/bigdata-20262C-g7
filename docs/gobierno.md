# Gobierno de datos (v3, entrega final)

Cubre todos los activos del MVP: qué son, quién responde por ellos, qué controles tienen y dónde está la evidencia. Los responsables salen de los roles del diseño (sección 10.4): **Agustín Ronda** (ingesta), **Pedro Salinas** (procesamiento y calidad) y **Jerónimo Esquivel** (serving, gobierno y documentación). La evidencia citada está en [`evidence/final/`](../evidence/final/README.md).

## Matriz por activo

| Activo | Responsable | Sensibilidad | Reglas de calidad | Métricas que se registran | Linaje | Acceso | Retención (sección 6.3) | Monitoreo y evidencia |
|---|---|---|---|---|---|---|---|---|
| Landing (`datalake/landing/`) | Agustín | PII: `users.email`; 85 recursos con la etiqueta `pii:true` | Ninguna: es el dato tal como llega | Filas por archivo (las cuenta `bronze_batch` como líneas de texto) | Origen de todo el lago | Solo lectura. `lake.write_parquet`, `reset_lake` y `apply_retention` se niegan a escribir o borrar dentro de Landing | Indefinida | Conservación Landing = Bronze + quarantine en `bronze_batch_*.md` |
| Bronze maestros (`bronze/<fuente>/ingest_date=D/`) | Agustín | Igual que Landing (incluye `email`) | Esquema explícito; fila ilegible → quarantine con `parse_error` | Leídas, escritas, rechazadas, archivos y bytes por fuente | `source_file`, `ingest_ts`, `ingest_date` | Equipo de datos | 90 días para snapshots (siempre queda el último); 13 meses para facturación, tickets, NPS y marketing | `bronze_batch_*.md`, run log, `retencion_seguridad_*.md` |
| Bronze eventos (`bronze/usage_events/ingest_date=D/batch_id=N/`) | Agustín | Sin PII | Esquema explícito; ilegible → quarantine; dedupe por `dedupe_key` con watermark de 1 hora sobre `ingest_ts` (D5) | Por micro-lote: filas leídas, watermark, estado, descartes por watermark y duplicados | `source_file`, `ingest_ts`, `batch_id`, `dedupe_key` | Equipo de datos | 13 meses | `bronze_stream_*.md` (progreso, checkpoint, reinicio) |
| Checkpoint (`_checkpoints/bronze_usage_events/`) | Agustín | Sin datos de negocio | No se edita a mano; se borra solo junto con Bronze de eventos (`reset_lake.py`); la retención no lo toca | Archivos leídos, offsets, lotes confirmados, estado | Registra qué archivos de Landing ya entraron | Solo el pipeline | Mientras exista el stream | `bronze_stream_*.md`; `test_recovery.py` |
| Silver `dim_org`, `dim_resource` | Pedro | `dim_resource.has_pii_tag` marca recursos con datos personales; no hay emails | Último snapshot y una fila por clave (SCD 1, D12); R10, R15 | Filas y flags por tabla | Desde Bronze, con `snapshot_date` | Equipo de datos y analistas | Se recalcula desde Bronze | `silver_calidad_*.md` |
| Silver `usage_events` (`silver/usage_events/event_date=D/`) | Pedro | Sin PII | R1, R3, R4, R6 bloqueantes; R2 dedupe; R5, R6, R7, R13 flags | Reporte por regla; conservación Bronze = Silver + quarantine + duplicados | Conserva `source_file`, `ingest_ts`, `ingest_date` y `batch_id` | Equipo de datos y analistas | Se recalcula desde Bronze | `silver_calidad_*.md`, `explain_silver_join_*.txt` |
| Silver `billing`, `tickets`, `nps`, `marketing_touches` | Pedro | Datos comerciales (facturación) | R1 (tickets sin severidad o fecha), R4 y R8 bloqueantes; R9 a R14 correcciones y flags | Conservación Bronze = Silver + quarantine + versiones reemplazadas; casos por regla | Conservan `source_file`, `ingest_ts`, `ingest_date` | Equipo de datos y analistas | Se recalcula desde Bronze | `silver_batch_calidad_*.md` |
| Silver `dim_user` | Pedro | Seudonimizado: `email_hash` (SHA-256) y `email_domain`, sin email (D30) | R4; R13 | Filas y flags | Igual que arriba | Equipo de datos | Se recalcula desde Bronze | `silver_batch_calidad_*.md` (columnas sin email) |
| Quarantine (`quarantine/`) | Pedro | Puede contener cualquier dato del registro original, salvo el email (excluido en `silver_dim_user`) | Registro original más `dq_errors` | Filas por regla | `source_file` del registro | Equipo de datos | 30 días (las particionadas por `ingest_date`); las de Silver se reescriben en cada corrida | `quarantine_muestras_*.md` (lote de prueba, D23) |
| Gold: 7 marts (`org_daily_usage_by_service`, `top_services_by_org_14d`, `tickets_by_org_date`, `tickets_by_severity_date`, `revenue_by_org_month`, `genai_tokens_by_org_date`, `cost_anomaly_mart`) | Pedro | Sin PII; costos y revenue por cliente (confidencial comercial) | Grano único y conciliación contra Silver en cada mart | Filas, grano, totales conciliados | `groupBy` sobre Silver (sección 8 del diseño); el ranking y las anomalías, sobre el mart diario | Analistas, FinOps, Soporte, Producto, serving | Se recalcula desde Silver | `gold_marts_*.md`, `gold_anomalias_*.md`, `explain_*.txt` |
| Cassandra/AstraDB, keyspace `cpa` (7 tablas) | Jerónimo | Igual que Gold | Una carga completa vacía cada tabla (`TRUNCATE`) y la vuelve a llenar desde Gold; una carga parcial es upsert por clave primaria; filas en Cassandra = filas en Gold para cada tabla (D26) | Filas por tabla, intentos de conexión fallidos, filas de cada consulta | Carga desde Gold en cada corrida | Token de aplicación del equipo | Se reescribe en cada carga | `serving_cassandra_*.md`, capturas `cql_p*.png` |
| Run log (`_meta/run_log/`) | Jerónimo | Sin datos de negocio | Un archivo por corrida que no se pisa, también si falla; las etapas salteadas quedan como `skipped` con el motivo | Por etapa: leídas, escritas, rechazadas, duplicadas, duración, estado, error | Una fila por etapa de cada corrida, con el `run_id` | Equipo de datos | Indefinida | `run_log_*.jsonl` |

## Calidad

- **Reglas.** R1 a R15 (sección 6.5 del diseño), en [`quality.py`](../src/cpa/quality.py) (eventos) y [`quality_batch.py`](../src/cpa/quality_batch.py) (maestros, facturación y tickets). Una función por regla.
- **Bloquear o marcar.** A quarantine va solo lo que no se puede interpretar o vincular: registros ilegibles, sin clave, con una organización o recurso inexistente, con una moneda desconocida o sin tasa de cambio. Lo raro pero posible se conserva con un flag, y Gold decide cómo usarlo.
- **Verificación.** Cada etapa controla conservación (CE1) y cada mart, su grano y sus totales contra Silver. Con los datos reales la quarantine queda vacía; un lote con errores inyectados ([`tests/fixtures/`](../tests/fixtures/README.md)) muestra un caso por regla.

## Metadatos y linaje

- **Por fila.** Bronze agrega `ingest_ts`, `ingest_date` y `source_file` (ruta relativa a Landing, por ejemplo `usage_events_stream/events_part_0007.jsonl`). Los eventos suman `batch_id` y `dedupe_key`. Silver los conserva, así que cada fila de Silver se puede rastrear hasta su archivo y su micro-lote.
- **Por tabla.** La matriz de trazabilidad de [`arquitectura_final.md`](arquitectura_final.md) une cada consulta con su tabla de Cassandra, su mart de Gold, sus tablas de Silver y sus fuentes.
- **Por corrida.** El run log guarda, para cada etapa, conteos, duración, estado y la configuración usada.
- **De negocio.** El [diccionario de datos](diccionario_datos.md) describe las columnas de cada zona y su regla de calidad.

## Observabilidad

- Run log con una fila por etapa y subetapa (24 en la primera corrida completa), errores con su traceback y etapas salteadas con su motivo.
- Por micro-lote del stream: filas, watermark, filas en el estado, descartes por watermark y duplicados (`recentProgress`).
- Duración de cada etapa y total de la corrida (CE4): algo más de 2 minutos con la muestra.
- Intentos de conexión fallidos a Cassandra, registrados en la etapa de serving.
- Planes físicos de Spark (`explain`) del join de Silver, del mart diario y del ranking de P2.

## Retención

[`scripts/apply_retention.py`](../scripts/apply_retention.py) aplica la política de la sección 6.3 con los límites de la sección `retention` de la configuración: borra las particiones `ingest_date` de Bronze y de quarantine que la superan. Por defecto solo lista (dry-run); con `--aplicar` borra. Nunca borra el último snapshot de un maestro, Landing, Silver, Gold ni el checkpoint (que tiene que seguir recordando qué archivos ya se leyeron). Silver y Gold se recalculan desde Bronze, así que heredan su retención. Con la muestra no hay nada vencido; la evidencia muestra qué borraría con una fecha de referencia 400 días después (`retencion_seguridad_*.md`). Lo prueba `test_recovery.py`.

## Secretos

- El token de AstraDB y el *secure connect bundle* no se versionan. `.gitignore` excluye `secure-connect*.zip`, `config/config.yaml` y los `.env`. El notebook final verifica en cada corrida que no haya tokens ni bundles en los archivos versionados (`retencion_seguridad_*.md`).
- En Colab, el token se guarda en Colab Secrets (`ASTRA_DB_TOKEN`) y el bundle se sube a `/content` o a `MyDrive/cpa/`. En local, se usan las variables de entorno `ASTRA_DB_TOKEN` y `ASTRA_DB_BUNDLE_PATH`, cargadas desde un archivo fuera del repo con permisos solo para el usuario.
- El código pide los secretos recién en la etapa de serving: el resto del pipeline corre sin credenciales. El Cassandra local de Docker no usa credenciales y solo escucha en la máquina.
- El token es de aplicación con rol *Database Administrator*, porque crea las tablas. Se revoca al cerrar la materia o si se expone, y se reemplaza por uno nuevo.
- Las evidencias guardan rutas relativas al repo y nunca el token.

## Datos personales

- `users.email` llega solo hasta Bronze. En Silver se reemplaza por `email_hash` y `email_domain` (D30) y no se guarda ni en la quarantine de Silver. `users` no llega a Gold ni a Cassandra.
- Los recursos con la etiqueta `pii:true` quedan marcados en `dim_resource.has_pii_tag`. Sus eventos no tienen datos personales (son métricas de uso), así que siguen al mart.
- Ninguna tabla de Gold ni de Cassandra tiene datos personales.

## Acceso

En el MVP el control de acceso es el repositorio privado del equipo y el token de AstraDB. En un despliegue real se haría por zona: permisos por directorio en HDFS o IAM por prefijo del bucket (Landing y Bronze solo para el equipo de datos; Silver y Gold para analistas), y roles de AstraDB de solo lectura para quien consulta.
