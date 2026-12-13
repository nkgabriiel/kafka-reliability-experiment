# R9: C3, C4 e C12 com 9 retentativas no retry (10 tentativas, como a V4)

- perdidos_total inclui o veneno; dlq_total conta os pedidos (venenos ou não) que chegaram a alguma DLQ
- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- esperado: em C4, V5 com DLQ perto de zero; em C3 e C12, V5 contém o veneno na DLQ e a V4 o perde

| cenario | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | concluidos_pct | p95_db_med | max_db_med |
|---|---|---|---|---|---|---|---|---|---|---|---|
| poison_r9 | v4 | 1 | 0 | 0 | 1 | 0 | 3.3 | 1/1 | 96.7 | 1.594 | 3.784 |
| poison_r9 | v5 | 1 | 0 | 0 | 1 | 1 | 0.0 | 0/1 | 96.7 | 47.016 | 47.549 |
| falha_transitoria_r9 | v4 | 1 | 0 | 0 | 0 | 0 | 0.0 | 0/1 | 100.0 | 2.533 | 3.019 |
| falha_transitoria_r9 | v5 | 1 | 0 | 0 | 0 | 0 | 0.0 | 0/1 | 100.0 | 20.992 | 21.668 |
| poison_10_r9 | v4 | 1 | 0 | 0 | 3 | 0 | 10.0 | 1/1 | 90.0 | 5.902 | 5.904 |
| poison_10_r9 | v5 | 1 | 0 | 0 | 3 | 3 | 0.0 | 0/1 | 90.0 | 96.587 | 97.133 |
