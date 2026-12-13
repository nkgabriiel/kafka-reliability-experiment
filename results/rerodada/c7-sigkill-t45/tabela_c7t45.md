# R3 (opcional): C7 com SIGKILL, session timeout de 6 s (a R3) e de 45 s

- se a recuperação a 45 s ficar perto de 45 s, o C7 com SIGKILL é dominado pelo session timeout; se ficar perto de 7 s, pelo tempo de subida do payment-service
- rec_db: da falha (relógio do banco) à conclusão do último pedido normal; mediana e mín.–máx.

| versao | problema_pct_6s | rec_db_med_6s | rec_db_min_max_6s | problema_pct_45s | rec_db_med_45s | rec_db_min_max_45s |
|---|---|---|---|---|---|---|
| v1 | 0.0 | 6.27 | 6.24–6.30 | 0.0 | 45.34 | 45.33–45.38 |
| v2 | 0.0 | 6.28 | 6.25–6.32 | 0.0 | 45.36 | 45.28–45.40 |
| v3 | 0.0 | 6.33 | 6.30–6.34 | 0.0 | 45.39 | 45.31–45.41 |
| v4 | 0.0 | 6.89 | 6.49–7.23 | 0.0 | 45.73 | 45.43–45.92 |
| v5 | 0.0 | 7.15 | 6.71–7.23 | 0.0 | 45.77 | 45.47–45.98 |
| v5b | 0.0 | 6.80 | 6.50–6.83 | 0.0 | 45.84 | 45.70–45.94 |
| v6 | 0.0 | 6.06 | 5.74–6.24 | 0.0 | 43.76 | 42.77–44.65 |
| v6b | 0.0 | 6.97 | 6.66–7.35 | 0.0 | 45.70 | 44.86–46.07 |
