# R6: variantes fora da sequência (sem deduplicação) em C1 e C2

- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- v4sd: producer idempotente + outbox; v6sd: producer idempotente + transações Kafka; V2 (só o producer idempotente) como referência
- esperado: v4sd e v6sd duplicam em C1 e C2; v6sd não prende pedidos

| cenario | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | rec_db_med | rec_db_min_max |
|---|---|---|---|---|---|---|---|---|---|---|
| kill_ack | v2 | 5 | 0 | 16 | 0 | 0 | 16.0 | 5/5 | 20.44 | 19.78–25.64 |
| kill_ack | v4sd | 5 | 0 | 15 | 0 | 0 | 15.0 | 5/5 | 23.92 | 16.72–26.16 |
| kill_ack | v6sd | 5 | 0 | 14 | 0 | 0 | 14.0 | 5/5 | 22.27 | 20.02–24.07 |
| kill_publicacao | v2 | 5 | 0 | 17 | 0 | 0 | 17.0 | 5/5 | 20.33 | 18.05–28.48 |
| kill_publicacao | v4sd | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 12.28 | 8.50–12.78 |
| kill_publicacao | v6sd | 5 | 0 | 13 | 0 | 0 | 13.0 | 5/5 | 24.13 | 21.90–26.32 |
