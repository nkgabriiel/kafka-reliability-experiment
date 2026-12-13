# R4: pedidos que não concluíram, com explicação

- 30 repetições, 2 pedidos sem concluir; trechos de log em casos_logs.md

| versao | cenario | repeticao | pedido_id | status | tentativas_pagamento | explicacao |
|---|---|---|---|---|---|---|
| v3 | falha_transitoria_obs120 | 7 | 8098b12b-16c9-4429-98c4-7d9796f2e4d1 | PENDENTE | 10 | descartado depois de 10 tentativas (tratamento padrão do Spring, sem DLQ) |
| v3 | falha_transitoria_obs120 | 10 | 3c5e3a40-9a34-4d74-858d-4aca0eb95007 | PENDENTE | 10 | descartado depois de 10 tentativas (tratamento padrão do Spring, sem DLQ) |
