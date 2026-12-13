# R6: variantes fora da sequência (sem deduplicação) em C1 e C2

- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- v4sd: producer idempotente + outbox; v6sd: producer idempotente + transações Kafka; V2 (só o producer idempotente) como referência
- esperado: v4sd e v6sd duplicam em C1 e C2; v6sd não prende pedidos

| cenario | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | rec_db_med | rec_db_min_max |
|---|---|---|---|---|---|---|---|---|---|---|
| kill_ack | v4sd | 1 | 0 | 5 | 0 | 0 | 25.0 | 1/1 | 21.77 | 21.77–21.77 |
| kill_ack | v6sd | 1 | 0 | 3 | 0 | 0 | 15.0 | 1/1 | 25.53 | 25.53–25.53 |
| kill_publicacao | v4sd | 1 | 0 | 0 | 0 | 0 | 0.0 | 0/1 | 11.63 | 11.63–11.63 |
| kill_publicacao | v6sd | 1 | 0 | 3 | 0 | 0 | 15.0 | 1/1 | 25.01 | 25.01–25.01 |
