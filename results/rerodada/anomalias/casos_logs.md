# R4: casos anômalos (pedidos que não concluíram)

## v3 / falha_transitoria_obs120 / rep 7: `8098b12b-16c9-4429-98c4-7d9796f2e4d1` (PENDENTE)

**Explicação:** descartado depois de 10 tentativas (tratamento padrão do Spring, sem DLQ) (tentativas no pagamento: 10)

`order-service` (2 linhas com o pedido)

```
2026-12-12T12:02:59.696Z  INFO 1 --- [order-service] [nio-8080-exec-8] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.o.pedido.PedidoService           : Recebendo novo pedido com 1 item(ns)
2026-12-12T12:02:59.696Z  INFO 1 --- [order-service] [nio-8080-exec-8] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.o.pedido.PedidoService           : Pedido persistido como PENDENTE, publicando evento (pedidos.criados)
```

`payment-service` (21 linhas com o pedido)

```
2026-12-12T12:02:59.701Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:02:59.702Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
2026-12-12T12:03:00.200Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:03:00.201Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
2026-12-12T12:03:00.663Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:03:00.664Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
2026-12-12T12:03:01.165Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:03:01.166Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
2026-12-12T12:03:01.666Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:03:01.667Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
2026-12-12T12:03:02.146Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:03:02.147Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
2026-12-12T12:03:02.647Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:03:02.648Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
2026-12-12T12:03:03.148Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:03:03.149Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
2026-12-12T12:03:03.648Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:03:03.650Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
2026-12-12T12:03:04.149Z  INFO 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:03:04.150Z  WARN 1 --- [payment-service] [ntainer#0-0-C-1] [pedidoId=8098b12b-16c9-4429-98c4-7d9796f2e4d1] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
Caused by: java.lang.IllegalStateException: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 8098b12b-16c9-4429-98c4-7d9796f2e4d1
```

`stock-service` (0 linhas com o pedido)

```
```

## v3 / falha_transitoria_obs120 / rep 10: `3c5e3a40-9a34-4d74-858d-4aca0eb95007` (PENDENTE)

**Explicação:** descartado depois de 10 tentativas (tratamento padrão do Spring, sem DLQ) (tentativas no pagamento: 10)

`order-service` (2 linhas com o pedido)

```
2026-12-12T12:05:42.662Z  INFO 1 --- [order-service] [nio-8080-exec-9] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.o.pedido.PedidoService           : Recebendo novo pedido com 1 item(ns)
2026-12-12T12:05:42.663Z  INFO 1 --- [order-service] [nio-8080-exec-9] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.o.pedido.PedidoService           : Pedido persistido como PENDENTE, publicando evento (pedidos.criados)
```

`payment-service` (21 linhas com o pedido)

```
2026-12-12T12:05:42.670Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:42.672Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
2026-12-12T12:05:43.170Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:43.172Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
2026-12-12T12:05:43.614Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:43.615Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
2026-12-12T12:05:44.070Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:44.071Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
2026-12-12T12:05:44.571Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:44.572Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
2026-12-12T12:05:45.072Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:45.073Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
2026-12-12T12:05:45.574Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:45.575Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
2026-12-12T12:05:45.595Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:45.596Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
2026-12-12T12:05:45.626Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:45.627Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
2026-12-12T12:05:46.128Z  INFO 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Processando pagamento, valor=10.0
2026-12-12T12:05:46.129Z  WARN 1 --- [payment-service] [ntainer#0-1-C-1] [pedidoId=3c5e3a40-9a34-4d74-858d-4aca0eb95007] b.c.g.p.p.kafka.PedidoCriadoListener     : Falha ao processar o pagamento: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
Caused by: java.lang.IllegalStateException: Falha aleatória simulada (FAILURE_RATE=50.0%) no pedido 3c5e3a40-9a34-4d74-858d-4aca0eb95007
```

`stock-service` (0 linhas com o pedido)

```
```

