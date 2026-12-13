# R5: C11 (queda do order-service) com session timeout de 45 s e de 6 s no order-service

- rec_db: da queda (relógio do banco) à conclusão do último pedido aceito; mediana e mín.–máx.
- rejeitados: pedidos recusados na porta de entrada enquanto o order-service estava fora
- hipótese (#48): se a recuperação cair de ~45 s para 6 a 7 s, ela vem da sessão do consumer do order-service

| timeout_order | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | rejeitados_med | rec_db_med | rec_db_min_max | rec_sond_med | p50_db_med | p95_db_med | max_db_med |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 45 s (padrão) | v1 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8 | 44.70 | 0.03–45.11 | 44.75 | 0.033 | 39.990 | 39.990 |
| 45 s (padrão) | v3 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8 | 44.73 | 0.03–45.14 | 44.79 | 0.033 | 40.408 | 40.408 |
| 45 s (padrão) | v4 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8 | 44.94 | 44.91–45.09 | 45.14 | 0.600 | 45.095 | 45.095 |
| 45 s (padrão) | v5 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8 | 45.04 | 44.90–45.13 | 45.28 | 0.944 | 45.606 | 45.606 |
| 45 s (padrão) | v6b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8 | 44.91 | 44.51–45.11 | 45.21 | 0.706 | 45.111 | 45.111 |
| 6 s | v1 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 7 | 6.12 | 0.03–6.13 | 6.39 | 0.032 | 1.358 | 1.358 |
| 6 s | v3 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 7 | 6.08 | 0.03–6.15 | 6.37 | 0.034 | 1.682 | 1.682 |
| 6 s | v4 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 8 | 6.23 | 5.96–6.97 | 6.65 | 0.976 | 6.479 | 6.479 |
| 6 s | v5 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 7 | 6.28 | 6.06–6.58 | 6.62 | 0.884 | 6.543 | 6.543 |
| 6 s | v6b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 7 | 6.42 | 5.77–6.92 | 6.54 | 0.868 | 6.272 | 6.272 |
