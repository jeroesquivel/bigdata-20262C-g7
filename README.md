# Cloud Provider Analytics: proyecto integrador de Big Data (ITBA 2C 2026)

Pipeline de datos para un proveedor de nube. Los eventos de uso se ingestan en streaming y los maestros de CRM y la facturación en batch. Con PySpark se procesan en un Data Lake en Parquet con cuatro zonas (Landing, Bronze, Silver y Gold), y los marts se publican en Cassandra/AstraDB.

Estado actual: **entrega final** (v3.0, 21/12/2026). El pipeline cubre las 8 fuentes, los tres dominios (FinOps, Soporte y Producto/GenAI), 7 tablas de Gold, las cinco consultas obligatorias desde Cassandra y un componente de anomalías. Versiones anteriores: entrega 1 (diseño, tag `v1.0-entrega1`, [`docs/diseno_entrega1.md`](docs/diseno_entrega1.md)) y entrega 2 (MVP mínimo, tag `v2.0-entrega2`).

| Para la evaluación | Dónde |
|---|---|
| Presentación ejecutiva | [docs/presentacion_final.pdf](docs/presentacion_final.pdf) |
| Video explicativo | _(link al video, a completar por el equipo)_ |
| Arquitectura final | [docs/arquitectura_final.md](docs/arquitectura_final.md) |
| Evidencias de la corrida | [evidence/final/](evidence/final/README.md) |

## Quickstart

El notebook [`notebooks/02_pipeline_final.ipynb`](notebooks/02_pipeline_final.ipynb) corre todo el pipeline: Landing → Bronze (batch y streaming) → Silver → Gold → anomalías → Cassandra, las cinco consultas, una segunda corrida para mostrar la idempotencia, las pruebas, la retención y el control de secretos. Tarda unos 5 minutos (más la instalación en Colab) y deja la evidencia en `evidence/final/`.

El notebook `01_pipeline_entrega2.ipynb` queda como evidencia de la entrega 2: corresponde al código del tag `v2.0-entrega2` y no corre con la API actual.

Versiones: Python 3.10 a 3.13, Java 17 (o 11), PySpark 3.5.3, spark-cassandra-connector 3.5.1 (lo descarga Spark), cassandra-driver 3.30.1 (ver [`requirements.txt`](requirements.txt)).

### En Google Colab (entorno de referencia)

1. Abrir Colab, *Archivo → Abrir notebook → GitHub*, buscar `jeroesquivel/bigdata-20262C-g7` y elegir `notebooks/02_pipeline_final.ipynb`. Entorno de ejecución por defecto (CPU).
2. Secretos de AstraDB (sin ellos el pipeline corre igual y solo se saltea la etapa de serving, que queda como `skipped` en el run log):
   - Token: ícono de llave (*Secrets*) → agregar `ASTRA_DB_TOKEN` con el token de aplicación (`AstraCS:...`) y activar *Acceso del notebook*.
   - Bundle: subir `secure-connect-<base>.zip` a `/content` desde el panel *Archivos* (o dejarlo en `MyDrive/cpa/`).
3. *Entorno de ejecución → Ejecutar todas*. La primera celda instala Java 17, clona el repo (rama `REPO_BRANCH`, por defecto `main`) en `/content/bigdata-20262C-g7` e instala `requirements.txt`. Colab trae otra versión de PySpark preinstalada; la celda instala la 3.5.3 antes de importarla.

El lago se genera en el disco de la sesión y se borra al cerrarla. En la sesión siguiente se vuelve a generar desde Landing, que viene con el repo (D22).

### En una máquina local

```bash
git clone https://github.com/jeroesquivel/bigdata-20262C-g7.git && cd bigdata-20262C-g7
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt jupyter
export JAVA_HOME=<ruta a un JDK 17 u 11>        # macOS con Homebrew: brew install openjdk@17 y
                                             # JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
# Opcional, para cargar AstraDB (nunca en el repo):
export ASTRA_DB_TOKEN='AstraCS:...'
export ASTRA_DB_BUNDLE_PATH=/ruta/a/secure-connect-<base>.zip
cd notebooks && jupyter nbconvert --to notebook --execute --inplace 02_pipeline_final.ipynb
```

También se puede abrir el notebook en Jupyter y ejecutarlo celda por celda. En Windows conviene usar WSL (Ubuntu): Spark 3.5 no soporta las versiones nuevas de Java y necesita `winutils` en Windows nativo.

### Plan B: Cassandra local en Docker (sin AstraDB)

Si AstraDB no está disponible (base hibernada, sin token o sin red), el serving puede ir a un Cassandra 4.1 local (D32). Las tablas y las consultas son las mismas; solo cambia la conexión.

```bash
docker compose -f infra/docker-compose.yml up -d     # tarda alrededor de 1 minuto en aceptar conexiones
export CPA_CASSANDRA_HOST=127.0.0.1                  # y no definir ASTRA_DB_TOKEN
cd notebooks && jupyter nbconvert --to notebook --execute --inplace 02_pipeline_final.ipynb
docker compose -f infra/docker-compose.yml down -v   # al terminar: borra el contenedor y sus datos
```

En Colab no hay Docker: ahí el serving va siempre a AstraDB.

### Pruebas

```bash
python -m pytest -q tests        # 35 pruebas, alrededor de 1,5 minutos; usan una sesión local de Spark y no necesitan red
```

El notebook también las corre (sección 9) y guarda la salida en `evidence/final/pytest_<run_id>.txt`.

| Archivo | Qué prueba |
|---|---|
| `test_quality.py` (6) | Reglas de calidad de los eventos y `dq_errors` |
| `test_silver.py` (2), `test_silver_batch.py` (6) | Dedupe de Silver, cada regla de facturación, tickets, usuarios y `dim_org`, última versión por clave, lote de prueba de punta a punta (quarantine y conservación) |
| `test_gold.py` (5) | Grano y totales de los marts, notas de crédito, CSAT y tasas de SLA, tokens GenAI, ranking de P2 (desempates, servicios sin uso) |
| `test_anomalies.py` (2) | Z-score robusto con una serie conocida y el caso MAD cero |
| `test_serving.py` (9) | Fallos de serving (reintentos, base caída, error no reintentable, sin destino) y que ninguna consulta ordene ni filtre en el cliente |
| `test_recovery.py` (5) | Stream cortado y reanudado, archivo nuevo, micro-lote reintentado, reinicio y reproceso, retención |

### Limpieza

```bash
python scripts/reset_lake.py              # borra Bronze, Silver, Gold, quarantine y checkpoints (pide confirmación)
python scripts/reset_lake.py --si --incluir-meta                                  # también el run log
python scripts/reset_lake.py --si --config tests/fixtures/config_fixture.yaml     # el lago del lote de prueba
```

Landing no se borra nunca. Bronze de eventos y el checkpoint del stream se borran siempre juntos, para no duplicar ni perder eventos.

### Retención

```bash
python scripts/apply_retention.py                     # lista qué particiones vencieron, sin borrar (dry-run)
python scripts/apply_retention.py --hoy 2027-01-25    # simula otra fecha de referencia
python scripts/apply_retention.py --aplicar           # borra lo vencido
```

Los plazos están en la sección `retention` de la configuración (sección 6.3 del diseño). Nunca borra el último snapshot de un maestro, Landing, Silver, Gold ni el checkpoint.

### Configuración

[`config/config.example.yaml`](config/config.example.yaml) tiene todos los parámetros: rutas del lago, Spark, streaming (`maxFilesPerTrigger`, watermark), umbrales de calidad y de anomalías, retención y serving (destino, reintentos, `top_n`). Para cambiar algo, copiarlo a `config/config.yaml` (ignorado por git). Las variables `CPA_LAKE_ROOT` y `CPA_EVIDENCE_DIR` cambian la raíz del lago y la carpeta de evidencia.

### Problemas conocidos

| Síntoma | Causa y solución |
|---|---|
| Spark no arranca o falla con errores de la JVM | Usar Java 17: Spark 3.5 soporta oficialmente Java 8, 11 y 17, no 21. Revisar `JAVA_HOME` |
| En Colab se usa otra versión de PySpark | Se importó PySpark antes de la primera celda. *Reiniciar sesión* y ejecutar todo desde el principio |
| `NoHostAvailable` o timeout al conectar con AstraDB | La base del plan gratuito se hiberna después de 48 horas sin uso. Reanudarla desde el portal (*Resume*) y esperar a que esté *Active* |
| La sección 7 dice "Se saltea" | Faltan `ASTRA_DB_TOKEN` o el bundle (ver el paso 2 del Quickstart), o `CPA_CASSANDRA_HOST` para el plan B |
| El serving falla después de 3 intentos | La base no responde. El error queda en el run log y Gold no se toca; reanudar la base (o levantar el Cassandra local) y volver a correr: la carga es idempotente |
| `pytest` falla con un error de Java en Windows | Correr en WSL o en Colab (ver "En una máquina local") |
| En una Mac, Spark usa la IP de la red en lugar de `127.0.0.1` | Ya está resuelto en `spark_session.py` (`SPARK_LOCAL_IP` y `spark.driver.host`) |

## Artefactos de la entrega final

| Ítem del checklist (consigna 9.3) | Dónde está |
|---|---|
| Pipeline completo batch y streaming | [src/cpa/pipeline.py](src/cpa/pipeline.py) (8 etapas); notebook 02, secciones 2 a 7 |
| Data Lake y arquitectura final consistentes | [docs/arquitectura_final.md](docs/arquitectura_final.md) (diagrama v3, componentes, trazabilidad consulta → tabla → mart → Silver → fuente); `tamanos_rutas_*.md` |
| Marts Gold de los dominios requeridos | FinOps: `org_daily_usage_by_service`, `revenue_by_org_month`, `top_services_by_org_14d`, `cost_anomaly_mart`; Soporte: `tickets_by_org_date`, `tickets_by_severity_date`; Producto: `genai_tokens_by_org_date` ([src/cpa/gold.py](src/cpa/gold.py)); `gold_marts_*.md` |
| Cinco consultas desde Cassandra/AstraDB | [cql/01_schema.cql](cql/01_schema.cql), [cql/02_queries.cql](cql/02_queries.cql), [src/cpa/serving.py](src/cpa/serving.py); `serving_cassandra_*.md` y capturas `cql_p1.png` a `cql_p5.png` |
| Analítica integrada | Anomalías de costo con z-score robusto en [src/cpa/anomalies.py](src/cpa/anomalies.py), publicadas en Cassandra (D11, D26); `gold_anomalias_*.md` |
| Calidad, quarantine, metadatos, linaje, seguridad y observabilidad | Reglas R1 a R15 en [quality.py](src/cpa/quality.py) y [quality_batch.py](src/cpa/quality_batch.py); [docs/gobierno.md](docs/gobierno.md); `silver_calidad_*.md`, `silver_batch_calidad_*.md`, `quarantine_muestras_*.md`, `retencion_seguridad_*.md`, `run_log_*.jsonl` |
| Idempotencia, pruebas, configuración externa y manejo de errores | `idempotencia_*.md` (33 tablas iguales entre dos corridas); 35 pruebas en [tests/](tests/); [config/config.example.yaml](config/config.example.yaml); errores y etapas salteadas en el run log |
| Repositorio sin secretos | `.gitignore`; verificación automática en el notebook, sección 10 |
| README Quickstart | Este archivo |
| Documentación técnica y diccionario | [docs/arquitectura_final.md](docs/arquitectura_final.md), [docs/diccionario_datos.md](docs/diccionario_datos.md), [docs/gobierno.md](docs/gobierno.md), [DECISIONS.md](DECISIONS.md), [docs/plan_correcciones.md](docs/plan_correcciones.md) (incluye la devolución de la entrega 2), [docs/backlog_final.md](docs/backlog_final.md) |
| Presentación ejecutiva | [docs/presentacion_final.pdf](docs/presentacion_final.pdf) (fuente editable: [docs/presentacion_final.html](docs/presentacion_final.html)) |
| Video explicativo | Link al inicio de este archivo |

## Estructura del repositorio

```text
README.md               este archivo
DECISIONS.md            decisiones tomadas, alternativas descartadas y preguntas abiertas
requirements.txt        dependencias con versión fija
config/                 configuración de ejemplo, sin secretos
src/cpa/                código del pipeline (una etapa por módulo)
notebooks/              00_exploracion.ipynb (entrega 1), 01_pipeline_entrega2.ipynb (entrega 2) y 02_pipeline_final.ipynb
cql/                    esquema (7 tablas) y consultas P1 a P5 de Cassandra/AstraDB
tests/                  pruebas con pytest y lote de prueba con errores inyectados (fixtures/)
scripts/                reset_lake.py y apply_retention.py
infra/                  docker-compose.yml con Cassandra local (plan B)
docs/                   diseño (entrega 1), arquitectura v2 y final, diccionario, gobierno, correcciones, backlog y presentación
datalake/landing/       datos de muestra de la cátedra (no se modifican)
evidence/               salidas de ejecución de cada entrega
```

Las carpetas `bronze/`, `silver/`, `gold/`, `quarantine/`, `_meta/` y `_checkpoints/` dentro de `datalake/`, y el lago del lote de prueba (`datalake_fixture/`), las genera el pipeline y no se suben al repo.

## Cómo reproducir la exploración (entrega 1)

`notebooks/00_exploracion.ipynb` perfila las 8 fuentes de Landing y genera `evidence/entrega1/perfil_landing.json`. Se corre desde `notebooks/` después de instalar `requirements.txt` (en Colab, primero `!pip install -r requirements.txt` desde la raíz del repo clonado). La ruta de Landing se puede cambiar con la variable de entorno `LANDING_DIR`.

## Convenciones

- Landing es de solo lectura: ningún proceso escribe, mueve ni modifica archivos de `datalake/landing/`.
- Nombres en `snake_case` y en inglés para tablas, columnas y rutas. Las rutas siguen el patrón `<zona>/<entidad>/<particion>=<valor>/` y los marts de Gold se llaman `<hecho>_by_<grano>`.
- Columnas técnicas en Bronze: `ingest_ts`, `source_file` e `ingest_date`.
- Los flags de calidad se calculan en Silver y son booleanos (`is_negative_cost`, `unit_imputed`, `is_cost_anomaly`, etc.). Las reglas bloqueantes que no se cumplen se listan en `dq_errors`, y esos registros van a quarantine.
- Todos los timestamps están en UTC (`spark.sql.session.timeZone=UTC`). Las ventanas de "últimos N días" se calculan contra `as_of_date`, que es configurable.
- Los secretos no se suben al repo. El token de AstraDB y el *secure connect bundle* van en variables de entorno o en Colab Secrets (ver [docs/gobierno.md](docs/gobierno.md#secretos)).
- Cada etapa registra filas leídas, escritas, rechazadas y duplicadas, y su duración, en `_meta/run_log/`. Las evidencias llevan el `run_id` en el nombre y no se pisan.
- Cada entrega se marca con un tag (`v1.0-entrega1`, `v2.0-entrega2`, `v3.0-final`). Lo que se cambie después del corte se registra como corrección a partir del feedback.
- Las decisiones técnicas importantes se anotan en `DECISIONS.md` antes de implementarlas.

## Limitaciones conocidas

- Con una muestra de 12,6 MB no se puede mostrar rendimiento a escala. La justificación de Big Data se apoya en una proyección explícita (sección 2 del documento de diseño); la evidencia de rendimiento son los planes físicos (`explain`), las particiones y los tamaños de archivo.
- Spark corre en modo local, en una sola máquina.
- Silver y Gold se recalculan completos en cada corrida (D7). A escala habría que recalcular solo las fechas afectadas (B11).
- Las anomalías no se pueden validar con precisión y recall porque no hay incidentes etiquetados; el umbral de 3,5 se justifica con la curva de sensibilidad (D26). No modela estacionalidad semanal.
- El hash del email no lleva sal secreta (D30): evita exponer el email, pero no impide un ataque de diccionario sobre emails conocidos.
- NPS y marketing llegan a Silver pero no tienen mart propio: no los pide ninguna consulta obligatoria.
- Las tablas de Cassandra particionadas por organización crecen sin límite con el tiempo; a escala habría que agregar el mes a la clave de partición.

## Próximos pasos

Ver [docs/backlog_final.md](docs/backlog_final.md#próximos-pasos-después-del-mvp).
