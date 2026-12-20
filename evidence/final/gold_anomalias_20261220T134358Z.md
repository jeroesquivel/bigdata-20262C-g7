# Anomalías de costo (MAD), corrida 20261220T134358Z

| threshold | rows_written | anomalies | anomalies_pct | pairs | pairs_mad_zero |
|---|---|---|---|---|---|
| 3.5 | 11050 | 130 | 1.18 | 262 | 0 |

## Sensibilidad al umbral

| umbral | anomalias | pct_filas | pares_org_servicio |
|---|---|---|---|
| 2.5 | 332 | 3.0 | 147 |
| 3.5 | 130 | 1.18 | 91 |
| 5.0 | 83 | 0.75 | 69 |

## Cinco anomalías con mayor score, con su contexto

| org_id | usage_date | service | daily_cost_usd | median_cost | times_median | anomaly_score |
|---|---|---|---|---|---|---|
| org_okep7y6w | 2025-07-03 | compute | 202.646 | 11.1426 | 18.19 | 47.0133 |
| org_x7eedtjv | 2025-07-09 | compute | 311.255 | 13.8981 | 22.4 | 45.7634 |
| org_okep7y6w | 2025-08-07 | compute | 191.8968 | 11.1426 | 17.22 | 44.3744 |
| org_w3zp08j3 | 2025-07-05 | networking | 27.4203 | 1.4849 | 18.47 | 38.388 |
| org_w3zp08j3 | 2025-07-16 | networking | 26.4157 | 1.4849 | 17.79 | 36.9011 |

## Anomalías frente a costos negativos (R5)

| is_cost_anomaly | filas | con_costo_negativo |
|---|---|---|
| True | 130 | 1 |
| False | 10920 | 207 |

## Anomalías por servicio

| service | count |
|---|---|
| compute | 36 |
| database | 23 |
| networking | 23 |
| storage | 19 |
| analytics | 15 |
| genai | 14 |

## Limitaciones

No modela estacionalidad semanal; necesita historia mínima por par (la muestra tiene entre 24 y 60 días); es univariado; sin incidentes etiquetados no se puede medir precisión ni recall, por eso el umbral se fija por literatura (Iglewicz y Hoaglin) y se informa su sensibilidad.
