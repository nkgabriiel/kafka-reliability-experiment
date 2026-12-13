# R2: varredura do intervalo do poller da outbox (C0)

- p50_db: mediana entre repetições do p50 pelo banco (data_conclusao - data_criacao)
- acima_v1_s: p50_db_med menos o da V1 no mesmo nível (a V1 não tem outbox: é o custo do poller)
- previsto_modelo_s: saltos pelo poller x intervalo/2 (3 saltos na V4 e na V6b, 1 na V6)
- checagem de integridade, C2 na V4 com poller de 50 ms: rep 1: dup=0 perd=0 valida=sim

| nivel_pedidos_s | intervalo_ms | versao | reps | p50_db_med | p50_db_min_max | p95_db_med | acima_v1_s | previsto_modelo_s |
|---|---|---|---|---|---|---|---|---|
| 2 | 50 | v4 | 1 | 0.139 | 0.139–0.139 | 0.171 | 0.106 | 0.075 |
| 2 | 50 | v6 | 1 | 0.061 | 0.061–0.061 | 0.087 | 0.028 | 0.025 |
| 2 | 500 | v1 | 1 | 0.033 | 0.033–0.033 | 0.069 | 0.000 |  |
| 2 | 500 | v4 | 1 | 0.934 | 0.934–0.934 | 1.163 | 0.901 | 0.750 |
| 2 | 500 | v6 | 1 | 0.356 | 0.356–0.356 | 0.527 | 0.323 | 0.250 |
| 10 | 250 | v4 | 1 | 0.525 | 0.525–0.525 | 0.642 |  | 0.375 |
| 10 | 250 | v6 | 1 | 0.180 | 0.180–0.180 | 0.297 |  | 0.125 |
