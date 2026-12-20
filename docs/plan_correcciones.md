# Plan de correcciones (entregas 2 y final)

## Devolución de la entrega 1

| Aspecto | Devolución |
|---|---|
| Nota | 10/10 |
| Correcciones pedidas | Ninguna |
| Penalización por uso de IA | 0,00 |
| Comentarios | El profesor la consideró una entrega de referencia y destacó el análisis del watermark: la simulación que muestra que un watermark sobre la fecha del evento descartaría entre el 46 % y el 92 % de los eventos, y la decisión de definirlo sobre `ingest_ts` (D5) |

Como no hubo correcciones pedidas, la tabla siguiente reúne las correcciones propias: inconsistencias que encontramos en el diseño al implementarlo y cambios de decisión. Prioridad: **alta** si afecta números o la ejecución, **media** si afecta la reproducibilidad o la trazabilidad, **baja** si es de redacción.

## Correcciones

| # | Qué se corrige | Prioridad | Responsable | Fecha | Estado y evidencia |
|---|---|---|---|---|---|
| C1 | El flujo MapReduce del mart (diseño, sección 8) separa el costo negativo con `< 0`, pero R5 marca los costos menores a −0,01. Eso deja 5 eventos (entre −0,01 y 0) en lugares distintos según dónde se mire. El mart toma el umbral de la configuración (`cost_negative_tolerance: -0.01`) | Alta | Pedro Salinas | 11/11/2026 | Hecho. [`src/cpa/gold.py`](../src/cpa/gold.py) usa `is_negative_cost`; `tests/test_gold.py` prueba que −0,005 se suma. El mart concilia contra Silver con 211 eventos negativos (`evidence/entrega2/gold_anomalias_*.md`) |
| C2 | El diseño (sección 8) dice que el mart sale en un archivo por reducer (8 archivos). Con 11.050 filas eso son 8 archivos chicos | Media | Pedro Salinas | 11/11/2026 | Hecho. Gold se escribe con `coalesce(1)`: un archivo por tabla (`evidence/entrega2/tamanos_rutas_*.md`) |
| C3 | Copia del lago a Drive (D22). Al implementar vimos que regenerar el lago desde Landing es más simple y rápido que copiar y restaurar cientos de archivos chicos | Media | Agustín Ronda | 11/11/2026 | Hecho. D22 reescrita en [`DECISIONS.md`](../DECISIONS.md). Las secciones 6.1, 6.8 y los riesgos R-3 y R-8 del diseño describen la versión anterior; la vigente está en [`arquitectura_v2.md`](arquitectura_v2.md) |
| C4 | Referencias a supuestos con el número equivocado en el diseño: la escala del CSAT citaba S5 (es S4) y el recálculo de eventos atrasados citaba S7 (es S6) | Baja | Jerónimo Esquivel | 13/11/2026 | Hecho en [`diseno_entrega1.md`](diseno_entrega1.md), secciones 3.3 y 7.3 |
| C5 | El README y el diseño citan el tag `v1.0-entrega1`, pero no existe en GitHub (verificado con `git ls-remote --tags` el 13/11/2026) | Media | Jerónimo Esquivel | 16/11/2026 | Hecho. Tags `v1.0-entrega1` (sobre `9be072f`) y `v2.0-entrega2` creados el 16/11/2026 |
| C6 | El README pedía Python 3.10 a 3.12. Colab hoy trae Python 3.13 y PySpark 4.0.4 preinstalado | Media | Agustín Ronda | 13/11/2026 | Hecho. Probado con Python 3.13, Java 17 y PySpark 3.5.3 (D2 se mantiene); el notebook instala la versión fijada en `requirements.txt`. Quickstart actualizado en el [README](../README.md) |
| C7 | La quarantine queda vacía con los datos reales, así que no se puede mostrar que funciona | Media | Pedro Salinas | 11/11/2026 | Hecho. Lote de prueba con errores inyectados (D23) en [`tests/fixtures/`](../tests/fixtures/README.md); muestras en `evidence/entrega2/quarantine_muestras_*.md` |
| C8 | El diccionario de datos cubría solo Landing y Bronze | Media | Jerónimo Esquivel | 13/11/2026 | Hecho. Se agregaron Silver y Gold en [`diccionario_datos.md`](diccionario_datos.md) |
| C9 | El diagrama v1 mostraba componentes que no se implementan en esta entrega | Media | Jerónimo Esquivel | 13/11/2026 | Hecho. Diagrama v2 con lo que corre en [`arquitectura_v2.md`](arquitectura_v2.md); el v1 queda en el diseño como referencia |

Las preguntas abiertas A1 a A7 siguen sin respuesta del profesor. En esta entrega se aplicó lo que proponíamos en cada una (por ejemplo, A2: los costos negativos van aparte en el mart; A4: el top-N de P2 se calcula en el cliente).

## Devolución de la entrega 2

| Aspecto | Devolución |
|---|---|
| Nota | 9,39/10 |
| Lo destacado | Ingesta completa (10): las 7 fuentes batch y los 43.200 eventos procesados. El watermark sobre `ingest_ts` "acota la memoria del dedupe sin destruir eventos históricos": el equipo separó lo atrasado para el negocio de lo atrasado para el estado del dedupe. Arquitectura consistente con lo implementado; Silver conserva los eventos y Gold concilia 11.050 claves |
| Serving / persistencia (8,5) | El top-N de P2 se obtiene leyendo 14 días de una partición y acumulando y ordenando en el cliente. Para una consulta conocida y repetitiva prefiere un ranking precalculado en Spark y una tabla orientada a `org_id` + `as_of_date` + `rank` |
| Procesamiento Spark (9,5) | Algunas decisiones de serving y Gold trasladan trabajo al consumidor que podría resolverse en el modelado previo |
| Pruebas y reproducibilidad (9,0) | Espera más cobertura de fallos en serving y de escenarios de recuperación |
| Defensa (9,5) | Preguntaría por la diferencia entre el watermark de ingesta y el de event time, y por el costo de hacer el top-N en el cliente |
| Mejora principal para la final | "Si una consulta está definida de antemano, el modelo de serving tiene que resolverla por diseño y no delegar una parte relevante de la agregación y el orden al cliente" |

## Correcciones para la entrega final

Todas con prioridad alta salvo C14 (media). Responsable: el equipo. Fecha: 20/12/2026.

| # | Qué se corrige | Prioridad | Estado y evidencia |
|---|---|---|---|
| C10 | P2 deja de sumar y ordenar en el cliente. Spark calcula `gold/top_services_by_org_14d` (cada organización, cada día de corte y los 6 servicios con su rank) y Cassandra lo sirve desde `top_services_by_org_14d` con `PRIMARY KEY ((org_id, as_of_date), rank)`; la consulta es `WHERE org_id = ? AND as_of_date = ? LIMIT N`. Reemplaza la respuesta a A4 y la parte de D25 sobre P2 | Alta | Hecho. D31; [`gold.py`](../src/cpa/gold.py) (`build_top_services_by_org_14d`), [`cql/`](../cql/); `test_gold.py` (ranking, desempate, servicios sin uso); notebook 02, sección 7 (mismo ranking que antes, 84 filas leídas contra 6) |
| C11 | Revisión query-first del resto: ninguna consulta suma, filtra ni ordena en el cliente. `sla_breach_rate`, `csat_avg`, `revenue_usd` y `cost_per_1k_tokens` se calculan en Gold; P3 tiene el calendario completo; las anomalías se sirven desde una tabla que solo tiene las marcadas | Alta | Hecho. D26, D27; tabla "qué hace Cassandra, qué hace el cliente" en [`arquitectura_final.md`](arquitectura_final.md); `test_serving.py` verifica que ninguna consulta use `ALLOW FILTERING` ni agregue |
| C12 | Fallos en serving: la conexión se reintenta (3 intentos, espera creciente) y cada intento queda en el run log; sin destino, la etapa queda como `skipped`; si la base no responde, el error queda registrado y Gold intacto; una carga cortada y repetida no duplica | Alta | Hecho. D32; [`tests/test_serving.py`](../tests/test_serving.py) (9 pruebas con una sesión falsa, sin red); notebook 02, sección 7 (recarga interrumpida) |
| C13 | Escenarios de recuperación: stream cortado a mitad de un micro-lote y reanudado con el mismo checkpoint, archivo nuevo después de terminar, micro-lote reintentado, reinicio del lago y reproceso, retención | Alta | Hecho. [`tests/test_recovery.py`](../tests/test_recovery.py) (5 pruebas) |
| C14 | D5 ampliada con la diferencia entre el watermark de ingesta y el de event time, y qué se resigna con cada uno; D31 con el costo del top-N en el cliente frente a precalcularlo | Media | Hecho. [`DECISIONS.md`](../DECISIONS.md), D5 y D31 |

Además del feedback, en la final se agregó un Cassandra local en Docker como plan B de la demo (consigna 8.4, D32) y se corrigieron dos definiciones al validar los conteos contra el perfil del diseño: R12 exige créditos positivos (D28) y R14 se evalúa antes que R10 (D33).
