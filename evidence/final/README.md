# Evidencia de la entrega final

Todos los archivos salen de una misma corrida completa de [`notebooks/02_pipeline_final.ipynb`](../../notebooks/02_pipeline_final.ipynb), con el lago vacío al empezar. El sufijo de cada archivo es el `run_id` de la corrida (fecha y hora UTC); las evidencias nunca se pisan. El notebook se sube con sus salidas, así que cada número también se puede ver en su celda.

Entorno de la corrida `20261220T134358Z`: Ubuntu 22.04 (WSL), Python 3.10.12, Java 11 (OpenJDK 11.0.33), PySpark 3.5.3 en `local[*]`. Esta corrida no tenía destino de serving, así que la etapa de serving quedó como `skipped` en el run log. La evidencia de serving (`serving_cassandra_*.md` y las capturas `cql_p*.png`) sale de la corrida en Colab con AstraDB; mientras no esté, la fila de serving de esta tabla queda pendiente.

| Archivo | Qué muestra | Resultado | Notebook |
|---|---|---|---|
| `bronze_batch_*.md` | Conteos Landing frente a Bronze de las 7 fuentes CSV, quarantine, archivos, bytes y ruta | Las 7 conservan sus filas (80, 800, 400, 1.000, 1.500, 92 y 240), 0 en quarantine | Sección 2 |
| `bronze_stream_*.md` | Progreso de cada micro-lote (`recentProgress`: watermark, filas en el estado, descartes), eventos fuera de orden, reinicio con el mismo checkpoint | 43.200 eventos en 12 micro-lotes de 3.600, 0 descartados por watermark, 0 duplicados; el reinicio lee 0 filas | Sección 3 |
| `silver_calidad_*.md` | Conservación y reporte por regla de los eventos y las dimensiones | Bronze 43.200 = Silver 43.200 + quarantine 0 + duplicados 0; R5: 211, R6: 2.038, R13: 7.371; `dim_org`: 1 NPS fuera de rango, 25 `enterprise_flag_mismatch`; `dim_resource`: 85 con PII | Sección 4 |
| `explain_silver_join_*.txt` | Plan físico del join con las dimensiones | `BroadcastHashJoin`, sin shuffle de los eventos | Sección 4 |
| `quarantine_muestras_*.md` | Muestras de quarantine del lote de prueba con errores inyectados (D23), no de los datos reales | Una muestra por regla bloqueante: eventos (R1, R3, R4, R6), registros ilegibles, facturación (R4, R8), tickets (R4) y usuarios (R4, sin email) | Sección 4.1 |
| `silver_batch_calidad_*.md` | Conservación de facturación, tickets, usuarios, NPS y marketing; casos por regla; notas de crédito | Las 5 conservan; R9: 160, créditos imputados: 137, R11: 13, R12: 9, CSAT fuera de rango: 40, R13: 209 y 232, R14: 172 | Sección 5 |
| `gold_marts_*.md` | Grano y conciliación con Silver de cada mart, con muestras | 5 de 5 concilian: 11.050 filas del mart diario (costo 147.433,98 USD), revenue 240 filas (160.155,79 USD), tickets 984 + 460, GenAI 1.131, ranking 28.800 | Sección 6 |
| `explain_gold_*.txt`, `explain_ranking_p2_*.txt` | Planes físicos del mart diario y del ranking de P2 | `HashAggregate` parcial y final con un `Exchange`; ranking con una ventana (`Window`) por organización y fecha de corte | Sección 6 |
| `gold_anomalias_*.md` | Anomalías con su sensibilidad al umbral y su contexto | 130 anomalías (1,18 %) con umbral 3,5; 332 con 2,5; 83 con 5; la mayor, 22,4 veces la mediana | Sección 6.5 |
| `serving_cassandra_*.md` | Destino, carga de las 7 tablas, filas en Cassandra frente a Gold, resultados de P1 a P5 y anomalías, P2 antes y ahora, recarga interrumpida | _Pendiente: corrida en Colab con AstraDB_ | Sección 7 |
| `cql_p1.png` … `cql_p5.png` | Capturas de las consultas de [`cql/02_queries.cql`](../../cql/02_queries.cql) en la consola CQL de AstraDB | _Pendiente: corrida en Colab con AstraDB_ | |
| `idempotencia_*.md` | Filas, archivos y sumas de control de 33 tablas antes y después de una segunda corrida completa | Sin cambios en las 33 | Sección 8 |
| `pytest_*.txt` | Salida de las pruebas | 35 pruebas pasan | Sección 9 |
| `retencion_seguridad_*.md` | Retención en dry-run (hoy y con una fecha 400 días después) y búsqueda de secretos en los archivos versionados | Hoy 0 particiones vencidas; a 400 días, 5; ningún secreto | Sección 10 |
| `run_log_*.jsonl` | Run log de las dos corridas: una fila por etapa con filas leídas, escritas, rechazadas y duplicadas, duración y estado | Todas las etapas en `ok`, salvo serving en `skipped` (sin destino) | Sección 11 |
| `tamanos_rutas_*.md` | Rutas del lago con cantidad de archivos y bytes | Una carpeta por micro-lote en Bronze, una partición por día en Silver de eventos, un archivo por tabla en Gold | Sección 11 |
| `resumen_*.md` | Criterios de éxito CE1 a CE5 | CE1, CE2 y CE3 se cumplen; CE4 131,4 s; CE5 queda pendiente de la corrida con AstraDB | Sección 11 |
