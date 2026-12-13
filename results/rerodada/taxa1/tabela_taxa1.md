# R10: C1 e C2 com chegada de 1 pedido/s (1ps) ao lado de 2 pedidos/s (2ps, a R0, mesma máquina)

- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- rec_db: da falha (relógio do banco) à conclusão do último pedido normal; mediana e mín.–máx.
- esperado: mesmo padrão de defeitos; recuperação mais parecida entre as versões a 1 pedido/s

| cenario | versao | problema_pct_2ps | reps_defeito_2ps | rec_db_med_2ps | rec_db_min_max_2ps | p95_db_med_2ps | problema_pct_1ps | reps_defeito_1ps | rec_db_med_1ps | rec_db_min_max_1ps | p95_db_med_1ps |
|---|---|---|---|---|---|---|---|---|---|---|---|
| kill_ack | v1 | 15.0 | 5/5 | 17.89 | 14.11–19.53 | 13.934 | 10.0 | 5/5 | 20.20 | 16.18–22.26 | 9.008 |
| kill_ack | v3 | 0.0 | 0/5 | 15.94 | 12.32–18.14 | 12.458 | 0.0 | 0/5 | 18.10 | 15.97–19.88 | 6.298 |
| kill_ack | v4 | 0.0 | 0/5 | 16.56 | 13.83–18.24 | 12.020 | 0.0 | 0/5 | 20.34 | 16.15–22.63 | 7.259 |
| kill_ack | v6b | 0.0 | 0/5 | 16.80 | 14.15–19.35 | 13.179 | 0.0 | 0/5 | 18.54 | 18.33–24.83 | 7.905 |
| kill_publicacao | v1 | 16.0 | 5/5 | 18.25 | 18.18–21.84 | 17.261 | 13.0 | 5/5 | 20.96 | 20.11–21.71 | 11.869 |
| kill_publicacao | v3 | 14.0 | 5/5 |  |  | 14.860 | 11.0 | 5/5 |  |  | 10.837 |
| kill_publicacao | v4 | 0.0 | 0/5 | 8.65 | 8.58–8.78 | 8.544 | 0.0 | 0/5 | 16.30 | 16.23–18.07 | 8.228 |
| kill_publicacao | v6b | 0.0 | 0/5 | 8.82 | 8.38–11.24 | 8.267 | 0.0 | 0/5 | 16.27 | 16.17–18.34 | 8.136 |
