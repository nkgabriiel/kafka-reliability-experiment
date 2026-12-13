package br.com.gabriel.pedidoeventos.payment_service.pagamento;

import br.com.gabriel.pedidoeventos.payment_service.evento.PagamentoProcessadoEvent;

/**
 * Resultado de processar um pedido: o pagamento gravado e o evento a publicar. {@code reemitido} indica que o
 * evento de entrada já tinha sido processado e o de saída foi reconstruído para ser publicado de novo (V3b).
 */
public record ProcessamentoPagamento(Pagamento pagamento, PagamentoProcessadoEvent evento, boolean reemitido) {

    public ProcessamentoPagamento(Pagamento pagamento, PagamentoProcessadoEvent evento) {
        this(pagamento, evento, false);
    }
}
