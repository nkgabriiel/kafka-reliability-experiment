# R7: V3b (a deduplicação reemite o evento de saída) em C1 e C2, V3 como referência

- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- esperado: V3b sem duplicados e sem presos; V3 com cerca de 13% presos em C2

| cenario | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | rec_db_med | rec_db_min_max |
|---|---|---|---|---|---|---|---|---|---|---|
| kill_ack | v3 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 21.69 | 15.62–23.58 |
| kill_ack | v3b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 21.72 | 15.85–26.38 |
| kill_publicacao | v3 | 5 | 0 | 0 | 14 | 0 | 14.0 | 5/5 |  |  |
| kill_publicacao | v3b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 22.36 | 20.65–26.98 |
