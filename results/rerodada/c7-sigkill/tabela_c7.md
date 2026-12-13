# R3: C7 com reinício gracioso (restart_consumer) e com SIGKILL (kill_consumer)

- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- rec_db: da falha (relógio do banco) à conclusão do último pedido normal; mediana e mín.–máx.
- session timeout de 6 s no consumer do pagamento nos dois cenários (o do estoque fica no padrão do cliente Kafka, 45 s)

| cenario | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | rec_db_med | rec_db_min_max | rec_sond_med | p95_db_med |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| restart_consumer | v1 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 7.97 | 7.73–8.04 | 8.31 | 7.283 |
| restart_consumer | v2 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 7.85 | 7.82–8.00 | 8.29 | 6.993 |
| restart_consumer | v3 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8.01 | 7.95–8.04 | 8.36 | 7.505 |
| restart_consumer | v4 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8.45 | 8.25–8.68 | 8.65 | 7.850 |
| restart_consumer | v5 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8.84 | 8.02–9.38 | 9.32 | 7.911 |
| restart_consumer | v5b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8.71 | 7.86–9.13 | 9.09 | 8.179 |
| restart_consumer | v6 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8.01 | 7.85–8.49 | 8.44 | 7.756 |
| restart_consumer | v6b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8.53 | 8.02–9.01 | 8.76 | 7.987 |
| kill_consumer | v1 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 6.27 | 6.24–6.30 | 6.66 | 5.734 |
| kill_consumer | v2 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 6.28 | 6.25–6.32 | 6.71 | 5.361 |
| kill_consumer | v3 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 6.33 | 6.30–6.34 | 6.64 | 5.412 |
| kill_consumer | v4 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 6.89 | 6.49–7.23 | 7.23 | 6.458 |
| kill_consumer | v5 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 7.15 | 6.71–7.23 | 7.24 | 6.155 |
| kill_consumer | v5b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 6.80 | 6.50–6.83 | 7.00 | 6.267 |
| kill_consumer | v6 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 6.06 | 5.74–6.24 | 6.33 | 5.714 |
| kill_consumer | v6b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 6.97 | 6.66–7.35 | 7.37 | 6.200 |
