package br.com.gabriel.pedidoeventos.order_service.pedido;

import br.com.gabriel.pedidoeventos.order_service.evento.EstoqueProcessadoEvent;
import br.com.gabriel.pedidoeventos.order_service.evento.ItemPedidoEvento;
import br.com.gabriel.pedidoeventos.order_service.evento.PagamentoProcessadoEvent;
import br.com.gabriel.pedidoeventos.order_service.evento.PedidoCriadoEvent;
import br.com.gabriel.pedidoeventos.order_service.evento.StatusPagamento;
import br.com.gabriel.pedidoeventos.order_service.idempotencia.DeduplicadorEventos;
import br.com.gabriel.pedidoeventos.order_service.kafka.PedidoEventoProducer;
import br.com.gabriel.pedidoeventos.order_service.pedido.dto.PedidoRequest;
import br.com.gabriel.pedidoeventos.order_service.pedido.dto.PedidoResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.NoSuchElementException;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class PedidoService {

    private static final String MDC_PEDIDO_ID = "pedidoId";

    private final PedidoRepository pedidoRepository;
    private final PedidoEventoProducer pedidoEventoProducer;
    private final DeduplicadorEventos deduplicador;

    @Transactional
    public Pedido criarPedido(PedidoRequest request) {
        UUID pedidoId = UUID.randomUUID();
        MDC.put(MDC_PEDIDO_ID, pedidoId.toString());
        try {
            log.info("Recebendo novo pedido com {} item(ns)", request.itens().size());

            Pedido pedido = new Pedido();
            pedido.setId(pedidoId);
            request.itens().forEach(itemRequest -> pedido.adicionarItem(
                    new ItemPedido(itemRequest.produtoId(), itemRequest.quantidade(), itemRequest.precoUnitario())));
            pedido.calcularValorTotal();
            pedidoRepository.save(pedido);

            log.info("Pedido persistido como PENDENTE, publicando evento (pedidos.criados)");
            pedidoEventoProducer.publicarNaTransacao(paraEvento(pedido));

            return pedido;
        } finally {
            MDC.remove(MDC_PEDIDO_ID);
        }
    }

    @Transactional(readOnly = true)
    public PedidoResponse buscarPorId(UUID id) {
        Pedido pedido = pedidoRepository.findById(id)
                .orElseThrow(() -> new NoSuchElementException("Pedido %s não encontrado".formatted(id)));
        return PedidoResponse.from(pedido);
    }

    @Transactional
    public void tratarPagamentoRecusado(PagamentoProcessadoEvent evento) {
        if (!deduplicador.registrarSeNovo(evento.eventId())) {
            log.warn("Evento {} já processado, descartando sem reprocessar", evento.eventId());
            return;
        }
        if (evento.status() != StatusPagamento.RECUSADO) {
            return;
        }
        Pedido pedido = pedidoRepository.findById(evento.pedidoId())
                .orElseThrow(() -> new NoSuchElementException("Pedido %s não encontrado".formatted(evento.pedidoId())));
        pedido.setStatus(StatusPedido.CANCELADO);
        registrarConclusao(pedido);
        pedido.setMotivoCancelamento(evento.motivoRecusa());
        log.info("Pedido cancelado por recusa de pagamento: {}", evento.motivoRecusa());
    }

    @Transactional
    public void atualizarStatusFinal(EstoqueProcessadoEvent evento) {
        if (!deduplicador.registrarSeNovo(evento.eventId())) {
            log.warn("Evento {} já processado, descartando sem reprocessar", evento.eventId());
            return;
        }
        Pedido pedido = pedidoRepository.findById(evento.pedidoId())
                .orElseThrow(() -> new NoSuchElementException("Pedido %s não encontrado".formatted(evento.pedidoId())));

        switch (evento.status()) {
            case ESTOQUE_RESERVADO -> {
                pedido.setStatus(StatusPedido.CONCLUIDO);
                registrarConclusao(pedido);
                log.info("Pedido concluído: estoque reservado com sucesso");
            }
            case ESTOQUE_INDISPONIVEL -> {
                pedido.setStatus(StatusPedido.CANCELADO);
                registrarConclusao(pedido);
                pedido.setMotivoCancelamento(evento.motivo());
                log.info("Pedido cancelado por estoque indisponível: {}", evento.motivo());
            }
        }
    }

    /**
     * V5b: o pagamento esgotou as tentativas e a mensagem foi isolada na DLQ. Leva o pedido a um estado final
     * (CANCELADO), em vez de deixá-lo PENDENTE para sempre. Não estorna nada: nesse ponto o pagamento nunca foi
     * aprovado. Idempotente: o mesmo evento da DLQ entregue de novo não faz nada.
     */
    @Transactional
    public void cancelarPorFalhaNoProcessamento(PedidoCriadoEvent evento) {
        if (!deduplicador.registrarSeNovo(evento.eventId())) {
            log.warn("Evento {} da DLQ já tratado, descartando sem reprocessar", evento.eventId());
            return;
        }
        pedidoRepository.findById(evento.pedidoId()).ifPresentOrElse(pedido -> {
            if (pedido.getStatus() == StatusPedido.PENDENTE) {
                pedido.setStatus(StatusPedido.CANCELADO);
                registrarConclusao(pedido);
                pedido.setMotivoCancelamento("Falha técnica no processamento do pagamento (mensagem isolada na DLQ)");
                log.info("Pedido cancelado: o processamento do pagamento esgotou as tentativas");
            }
        }, () -> log.warn("Pedido {} da DLQ não encontrado; nada a cancelar", evento.pedidoId()));
    }

    /**
     * Rerodada (M1): grava o instante em que o pedido chegou a um estado final pela PRIMEIRA vez. Sem dedupe (V1, V2),
     * o evento final pode chegar duas vezes, e a segunda não pode empurrar o instante para depois.
     */
    private static void registrarConclusao(Pedido pedido) {
        if (pedido.getDataConclusao() == null) {
            pedido.setDataConclusao(Instant.now());
        }
    }

    private PedidoCriadoEvent paraEvento(Pedido pedido) {
        return new PedidoCriadoEvent(
                UUID.randomUUID(),
                pedido.getId(),
                pedido.getItens().stream()
                        .map(item -> new ItemPedidoEvento(item.getProdutoId(), item.getQuantidade(), item.getPrecoUnitario()))
                        .toList(),
                pedido.getValorTotal(),
                Instant.now()
        );
    }
}