# Silver batch, corrida 20261220T134358Z

## Conservación (Bronze = Silver + quarantine + versiones reemplazadas)

| tabla | bronze | silver | quarantine | versiones_reemplazadas | conserva |
|---|---|---|---|---|---|
| billing | 240 | 240 | 0 | 0 | True |
| tickets | 1000 | 1000 | 0 | 0 | True |
| dim_user | 800 | 800 | 0 | 0 | True |
| nps | 92 | 92 | 0 | 0 | True |
| marketing_touches | 1500 | 1500 | 0 | 0 | True |

## Reglas y flags

| tabla | regla | tipo | casos |
|---|---|---|---|
| billing | fx_suspect | flag | 160 |
| billing | credits_imputed | flag | 137 |
| billing | is_credit_note | flag | 13 |
| billing | credits_exceed_subtotal | flag | 9 |
| tickets | is_open | flag | 240 |
| tickets | csat_out_of_range | flag | 40 |
| tickets | is_before_org_signup | flag | 209 |
| tickets | csat_on_open_ticket | flag | 172 |
| dim_user | is_login_before_created | flag | 232 |
| nps | nps_out_of_range | flag | 0 |

## Notas de crédito (R11)

| invoice_id | org_id | month | currency | subtotal | credits | taxes | fx_rate_applied | revenue_usd | credits_exceed_subtotal |
|---|---|---|---|---|---|---|---|---|---|
| inv_0kg6umh4 | org_ktakpuxq | 2025-08-01 | ARS | -1355.74 | 0.0 | -284.71 | 0.00157 | -2.575507 | False |
| inv_3tlo1i7x | org_x7eedtjv | 2025-08-01 | USD | -879.97 | 56.93 | -184.79 | 1.0 | -1121.69 | True |
| inv_4dqxin67 | org_pac56t4u | 2025-08-01 | USD | -701.47 | 2.71 | -147.31 | 1.0 | -851.49 | True |
| inv_93pomv7m | org_phr62gds | 2025-08-01 | ARS | -644.77 | 0.0 | -135.4 | 0.00135 | -1.05323 | False |
| inv_9rvn97y8 | org_vyie6ivw | 2025-08-01 | USD | -910.68 | 70.98 | -191.24 | 1.0 | -1172.9 | True |
| inv_b17zyqzs | org_nam148p0 | 2025-07-01 | USD | -810.1 | 17.86 | -170.12 | 1.0 | -998.08 | True |
| inv_bmzw7539 | org_i7p5tb94 | 2025-08-01 | USD | -849.43 | 18.2 | -178.38 | 1.0 | -1046.01 | True |
| inv_eskzadbs | org_g8sbi4q2 | 2025-06-01 | USD | -570.69 | 0.0 | -119.84 | 1.0 | -690.53 | False |
| inv_gblckuhy | org_phr62gds | 2025-06-01 | USD | -696.82 | 2.12 | -146.33 | 1.0 | -845.27 | True |
| inv_gx8uwtk7 | org_g0fn9xuy | 2025-08-01 | USD | -1125.54 | 3.42 | -236.36 | 1.0 | -1365.32 | True |
| inv_jwe46xaa | org_afeyuhz1 | 2025-06-01 | USD | -1671.83 | 3.6 | -351.08 | 1.0 | -2026.51 | True |
| inv_mymmhlk1 | org_nam148p0 | 2025-06-01 | USD | -538.22 | 1.21 | -113.03 | 1.0 | -652.46 | True |
| inv_sy80w5gs | org_ly8ozcyw | 2025-08-01 | EUR | -1095.1 | 0.0 | -229.97 | 0.9981 | -1322.552367 | False |

## dim_user sin email

Columnas: user_id, org_id, email_hash, email_domain, role, active, created_at, last_login, is_login_before_created, source_file, ingest_ts, ingest_date.
