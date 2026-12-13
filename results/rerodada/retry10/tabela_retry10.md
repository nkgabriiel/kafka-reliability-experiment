# R9: C3, C4 e C12 com 9 retentativas no retry (10 tentativas, como a V4)

- perdidos_total inclui o veneno; dlq_total conta os pedidos (venenos ou não) que chegaram a alguma DLQ
- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- esperado: em C4, V5 com DLQ perto de zero; em C3 e C12, V5 contém o veneno na DLQ e a V4 o perde

| cenario | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | concluidos_pct | p95_db_med | max_db_med |
|---|---|---|---|---|---|---|---|---|---|---|---|
| poison_r9 | v4 | 5 | 0 | 0 | 5 | 0 | 3.3 | 5/5 | 96.7 | 2.050 | 3.009 |
| poison_r9 | v5 | 5 | 0 | 0 | 5 | 5 | 0.0 | 0/5 | 96.7 | 46.937 | 48.486 |
| poison_r9 | v5b | 5 | 0 | 0 | 0 | 5 | 0.0 | 0/5 | 96.7 | 47.098 | 47.576 |
| poison_r9 | v6 | 5 | 0 | 0 | 5 | 5 | 0.0 | 0/5 | 96.7 | 49.041 | 49.932 |
| poison_r9 | v6b | 5 | 0 | 0 | 5 | 5 | 0.0 | 0/5 | 96.7 | 46.677 | 48.225 |
| falha_transitoria_r9 | v4 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 100.0 | 2.046 | 3.584 |
| falha_transitoria_r9 | v5 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 100.0 | 37.222 | 37.232 |
| falha_transitoria_r9 | v5b | 5 | 0 | 0 | 0 | 1 | 0.0 | 0/5 | 99.5 | 51.844 | 52.345 |
| falha_transitoria_r9 | v6 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 100.0 | 24.042 | 24.725 |
| falha_transitoria_r9 | v6b | 5 | 0 | 0 | 1 | 1 | 0.0 | 0/5 | 99.5 | 26.615 | 26.988 |
| poison_10_r9 | v4 | 5 | 0 | 0 | 15 | 0 | 10.0 | 5/5 | 90.0 | 4.219 | 5.235 |
| poison_10_r9 | v5 | 5 | 0 | 0 | 15 | 15 | 0.0 | 0/5 | 90.0 | 94.308 | 96.074 |
| poison_10_r9 | v5b | 5 | 0 | 0 | 0 | 15 | 0.0 | 0/5 | 90.0 | 96.255 | 96.256 |
| poison_10_r9 | v6 | 5 | 0 | 0 | 15 | 15 | 0.0 | 0/5 | 90.0 | 52.532 | 89.528 |
| poison_10_r9 | v6b | 5 | 0 | 0 | 15 | 15 | 0.0 | 0/5 | 90.0 | 91.766 | 91.766 |
