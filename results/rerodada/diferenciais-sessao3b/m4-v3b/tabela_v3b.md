# R7: V3b (a deduplicação reemite o evento de saída) em C1 e C2, V3 como referência

- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- esperado: V3b sem duplicados e sem presos; V3 com cerca de 13% presos em C2

| cenario | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | rec_db_med | rec_db_min_max |
|---|---|---|---|---|---|---|---|---|---|---|
| kill_ack | v3 | 1 | 0 | 0 | 0 | 0 | 0.0 | 0/1 | 19.55 | 19.55–19.55 |
| kill_ack | v3b | 1 | 0 | 0 | 0 | 0 | 0.0 | 0/1 | 16.29 | 16.29–16.29 |
| kill_publicacao | v3 | 1 | 0 | 0 | 3 | 0 | 15.0 | 1/1 |  |  |
| kill_publicacao | v3b | 1 | 0 | 0 | 0 | 0 | 0.0 | 0/1 | 20.15 | 20.15–20.15 |
