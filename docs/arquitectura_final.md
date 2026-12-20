# Arquitectura final (v3)

| | |
|---|---|
| **Versión** | v3.0 (20/12/2026) |
| **Reemplaza a** | [Arquitectura v2](arquitectura_v2.md) (13/11/2026) y el diagrama v1.0 del [documento de diseño](diseno_entrega1.md#41-diagrama-v10-04102026) |
| **Alcance** | Solo lo que está implementado y corre en el notebook [`02_pipeline_final.ipynb`](../notebooks/02_pipeline_final.ipynb) |

El patrón sigue siendo híbrido (D1): Structured Streaming solo ingesta los eventos en Bronze; los maestros, la facturación y los tickets entran en batch, y Silver y Gold se recalculan en batch sobre Bronze. Gold se publica en Cassandra: AstraDB en Colab o, como plan B, un Cassandra local en Docker (D32). Cada consulta obligatoria tiene su tabla y lee una sola partición.

## Diagrama

```mermaid
flowchart LR
  subgraph LAND["Landing (solo lectura)"]
    CSV["7 CSV<br/>orgs, users, resources,<br/>tickets, NPS, marketing, billing"]
    EVT["usage_events_stream<br/>120 JSONL (v1 y v2)"]
  end

  subgraph SPARK["PySpark 3.5.3, local[*] (Colab o local)"]
    BB["bronze_batch<br/>read.csv con esquema explícito,<br/>PERMISSIVE"]
    BS["bronze_stream<br/>readStream.json, maxFilesPerTrigger=10,<br/>availableNow, watermark 1 h sobre ingest_ts,<br/>dropDuplicatesWithinWatermark, foreachBatch"]
    SV["silver<br/>dim_org, dim_resource, usage_events<br/>R1-R7, R10, R13, R15, join broadcast"]
    SB["silver_batch<br/>billing, tickets, dim_user, nps, marketing<br/>última versión por clave, R1, R4, R8-R14"]
    GD["gold<br/>6 marts + ranking de P2<br/>grano único y conciliación"]
    AN["anomalies<br/>z-score robusto (MAD), umbral 3,5"]
    SR["serving<br/>esquema y consultas: cassandra-driver<br/>carga: spark-cassandra-connector<br/>reintentos de conexión"]
  end

  subgraph LAKE["Data Lake: Parquet snappy (datalake/)"]
    B[("Bronze<br/>7 fuentes por ingest_date<br/>usage_events por ingest_date/batch_id")]
    S[("Silver<br/>3 dims + usage_events por event_date<br/>billing, tickets, nps, marketing")]
    G[("Gold<br/>7 tablas")]
    Q[("Quarantine<br/>registro original + dq_errors")]
    M[("_meta/run_log<br/>_checkpoints")]
  end

  subgraph SERV["Cassandra · keyspace cpa"]
    A[("AstraDB (Colab)<br/>o Cassandra local (Docker, plan B)<br/>7 tablas query-first")]
  end
  C["P1 a P5 + anomalías<br/>CQL, una partición por consulta"]

  CSV --> BB --> B
  EVT ==> BS ==> B
  BB -. "parse_error" .-> Q
  BS -. "parse_error" .-> Q
  BS -. "checkpoint" .-> M
  B --> SV --> S
  B --> SB --> S
  SV -. "R1, R3, R4, R6" .-> Q
  SB -. "R1, R4, R8" .-> Q
  S --> GD --> G
  G --> AN --> G
  G --> SR --> A --> C

  subgraph TRANS["Transversales"]
    T1["config.yaml + secretos por variables de entorno o Colab Secrets"]
    T2["run_log: una fila por etapa (ok, error o skipped)"]
    T3["evidence/final: evidencias con run_id en el nombre"]
    T4["pytest: 35 pruebas (reglas, marts, fallos de serving, recuperación)"]
    T5["scripts/reset_lake.py y scripts/apply_retention.py"]
  end

  classDef stream fill:#fff3e0,stroke:#e8590c,color:#000
  class EVT,BS stream
```

En naranja y con flechas gruesas está el camino streaming; el resto es batch. Las líneas punteadas son los registros que van a quarantine y el estado del stream.

## Componentes

| Capa | Componente | Código | Qué hace | Decisiones |
|---|---|---|---|---|
| Configuración | `config` | [`config.py`](../src/cpa/config.py), [`config.example.yaml`](../config/config.example.yaml) | Rutas del lago, parámetros de cada etapa, retención, destino de serving y secretos por variables de entorno | D22, D32 |
| Sesión | `spark_session` | [`spark_session.py`](../src/cpa/spark_session.py) | UTC, `shuffle.partitions=8`, overwrite dinámico y, solo para serving, el conector contra AstraDB o Cassandra local | D2, D7, D32 |
| Ingesta batch | `bronze_batch` | [`bronze_batch.py`](../src/cpa/bronze_batch.py) | Las 7 fuentes CSV a `bronze/<fuente>/ingest_date=D/`; las filas ilegibles a quarantine | D6, D7 |
| Ingesta streaming | `bronze_stream` | [`bronze_stream.py`](../src/cpa/bronze_stream.py) | 120 JSONL en 12 micro-lotes, dedupe por `dedupe_key`, checkpoint, una carpeta por `batch_id` | D4, D5 |
| Calidad | `quality`, `quality_batch` | [`quality.py`](../src/cpa/quality.py), [`quality_batch.py`](../src/cpa/quality_batch.py) | Una función por regla (R1 a R15); bloqueantes en `dq_errors`, el resto como flags | D8, D13, D15, D17 a D21, D33 |
| Silver | `silver`, `silver_batch` | [`silver.py`](../src/cpa/silver.py), [`silver_batch.py`](../src/cpa/silver_batch.py) | Dimensiones, eventos (join broadcast, dedupe), facturación, tickets, usuarios sin email, NPS y marketing | D6, D12, D14, D30 |
| Gold | `gold` | [`gold.py`](../src/cpa/gold.py) | Los marts de los tres dominios y el ranking de P2, con grano y conciliación | A2, D27 a D29, D31 |
| Analítica | `anomalies` | [`anomalies.py`](../src/cpa/anomalies.py) | `cost_anomaly_mart`: z-score robusto, sensibilidad y contexto | D11, D26 |
| Serving | `serving` | [`serving.py`](../src/cpa/serving.py), [`cql/`](../cql/) | Esquema, carga de 7 tablas por upsert, control contra Gold, P1 a P5 con sentencias preparadas, reintentos | D9, D25 a D27, D31, D32 |
| Orquestación | `pipeline` y notebook | [`pipeline.py`](../src/cpa/pipeline.py), [`02_pipeline_final.ipynb`](../notebooks/02_pipeline_final.ipynb) | Etapas en orden; comparación de 33 tablas (más las de Cassandra) entre dos corridas | D10 |
| Observabilidad | `run_log`, `evidence` | [`run_log.py`](../src/cpa/run_log.py), [`evidence.py`](../src/cpa/evidence.py) | Una fila por etapa (también las fallidas y las salteadas) y evidencias que no se pisan | |
| Operación | scripts | [`reset_lake.py`](../scripts/reset_lake.py), [`apply_retention.py`](../scripts/apply_retention.py), [`infra/docker-compose.yml`](../infra/docker-compose.yml) | Reinicio del lago, retención (dry-run por defecto) y Cassandra local | D22, D32 |

## Trazabilidad: consulta → Cassandra → Gold → Silver → fuente

| Consulta (consigna 7.4) | Usuario | Tabla de Cassandra y clave | Qué hace Cassandra | Qué hace el cliente | Mart de Gold | Silver | Landing |
|---|---|---|---|---|---|---|---|
| P1. Costos y requests diarios por organización y servicio en un rango | FinOps | `org_daily_usage_by_service` `((org_id), usage_date DESC, service)` | Lee una partición y corta el rango de fechas | Nada | `org_daily_usage_by_service` | `usage_events`, `dim_org`, `dim_resource` | `usage_events_stream`, `customers_orgs`, `resources` |
| P2. Top-N servicios por costo en los últimos 14 días | FinOps | `top_services_by_org_14d` `((org_id, as_of_date), rank ASC)` | Lee una partición de 6 filas ya ordenadas y aplica `LIMIT N` | Nada (antes sumaba y ordenaba 84 filas, C10) | `top_services_by_org_14d` ← `org_daily_usage_by_service` | `usage_events` | `usage_events_stream` |
| P3. Tickets críticos y tasa de SLA breach por día, 30 días | Soporte | `tickets_by_severity_date` `((severity), ticket_date DESC)` | Lee la partición `critical` y corta 30 días | Nada (tasa y calendario completo vienen de Gold) | `tickets_by_severity_date` ← `tickets_by_org_date` | `tickets`, `dim_org` | `support_tickets`, `customers_orgs` |
| P4. Revenue mensual con créditos e impuestos, en USD | FinOps | `revenue_by_org_month` `((org_id), month DESC)` | Lee una partición y corta los meses | Nada | `revenue_by_org_month` | `billing`, `dim_org` | `billing_monthly`, `customers_orgs` |
| P5. Tokens GenAI y costo estimado por día | Producto | `genai_tokens_by_org_date` `((org_id), usage_date DESC)` | Lee una partición y corta el rango | Nada (el costo por 1.000 tokens viene de Gold) | `genai_tokens_by_org_date` | `usage_events` (servicio `genai`) | `usage_events_stream` (v2) |
| Anomalías de costo de una organización | FinOps | `cost_anomalies_by_org` `((org_id), usage_date DESC, service)` | Lee una partición que solo tiene filas marcadas | Nada (antes habría filtrado `is_cost_anomaly`, C11) | `cost_anomaly_mart` | `usage_events` | `usage_events_stream` |

Los criterios de éxito del diseño se verifican en la última sección del notebook (`resumen_*.md`): conservación (CE1), unicidad de `event_id` (CE2), idempotencia (CE3), duración de la corrida (CE4), consultas desde Cassandra (CE5) y reproducibilidad desde el Quickstart (CE6).

## Qué cambió respecto de la v2

| Tema | v2 (entrega 2) | v3 (final) | Por qué |
|---|---|---|---|
| Silver | `usage_events`, `dim_org`, `dim_resource` | Suma `billing`, `tickets`, `dim_user` (sin email), `nps` y `marketing_touches`; `dim_org` con R10 y R15; `dim_resource` con etiquetas y PII | Consigna 7.2 y 7.3 (B1 a B3) |
| Gold | 2 tablas | 7 tablas: los marts de los tres dominios y el ranking de P2 | Consigna 7.3 (B4) |
| Serving | 1 tabla; P2 sumaba y ordenaba en el cliente | 7 tablas; ninguna consulta trabaja en el cliente | Feedback de la entrega 2 (C10, C11; D31) |
| Destino de serving | Solo AstraDB | AstraDB o Cassandra local en Docker, con reintentos de conexión | Consigna 8.4: plan alternativo (D32); feedback: fallos de serving (C12) |
| Anomalías | Solo en Parquet | También en Cassandra, solo las marcadas y con contexto | Consigna 7.2; D26 |
| Pruebas | 11 | 35, con fallos de serving y escenarios de recuperación | Feedback de la entrega 2 (C12, C13) |
| Gobierno | Preliminar | Final: retención aplicada, email hasheado, verificación de secretos, etapas salteadas en el run log | Consigna 7.2 (B7) |
| Notebook | `01_pipeline_entrega2.ipynb` | `02_pipeline_final.ipynb`; el 01 queda como evidencia de la entrega 2 | |

## Vistas física y de despliegue

| Vista | Final |
|---|---|
| Física | Parquet snappy en `datalake/` (disco local de Colab o de la máquina); Spark 3.5.3 en `local[*]` con Java 17 (o 11); AstraDB Serverless (AWS us-east-2) o Cassandra 4.1 en Docker |
| Despliegue | Un notebook que se corre de punta a punta. En Colab clona el repo, instala `requirements.txt` y toma los secretos de Colab Secrets; en local, de variables de entorno. Las pruebas corren con `pytest` sin red |
| Escala | Con la muestra (12,6 MB) la corrida tarda algo más de 2 minutos. Con el volumen proyectado del diseño (sección 2) haría falta un clúster, recalcular solo las fechas afectadas (B11) y agregar el mes a las claves de partición por organización |
