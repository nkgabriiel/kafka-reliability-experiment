# R0: calibração entre máquinas (integridade)

- antiga: results/bateria/matriz-completa (i7-8700K); nova: results/rerodada/calibracao (ver config.json)
- pct: % média de pedidos com problema (duplicados + perdidos sem rastro); reps: repetições com defeito
- concorda: as duas máquinas têm (ou não têm) defeito na mesma célula

| cenario | versao | antiga_pct | antiga_reps | antiga_dup | antiga_perd | nova_pct | nova_reps | nova_dup | nova_perd | concorda |
|---|---|---|---|---|---|---|---|---|---|---|
| kill_ack | v1 | 18.0 | 5/5 | 3.6 | 0.0 | 15.0 | 5/5 | 3.0 | 0.0 | sim |
| kill_ack | v3 | 0.0 | 0/5 | 0.0 | 0.0 | 0.0 | 0/5 | 0.0 | 0.0 | sim |
| kill_ack | v4 | 0.0 | 0/5 | 0.0 | 0.0 | 0.0 | 0/5 | 0.0 | 0.0 | sim |
| kill_ack | v6b | 0.0 | 0/5 | 0.0 | 0.0 | 0.0 | 0/5 | 0.0 | 0.0 | sim |
| kill_publicacao | v1 | 15.0 | 5/5 | 3.0 | 0.0 | 16.0 | 5/5 | 3.2 | 0.0 | sim |
| kill_publicacao | v3 | 13.0 | 5/5 | 0.0 | 2.6 | 14.0 | 5/5 | 0.0 | 2.8 | sim |
| kill_publicacao | v4 | 0.0 | 0/5 | 0.0 | 0.0 | 0.0 | 0/5 | 0.0 | 0.0 | sim |
| kill_publicacao | v6b | 0.0 | 0/5 | 0.0 | 0.0 | 0.0 | 0/5 | 0.0 | 0.0 | sim |
