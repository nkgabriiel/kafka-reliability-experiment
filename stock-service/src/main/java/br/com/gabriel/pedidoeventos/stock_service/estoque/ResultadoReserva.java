package br.com.gabriel.pedidoeventos.stock_service.estoque;

import br.com.gabriel.pedidoeventos.stock_service.evento.EstoqueProcessadoEvent;

/** Resultado de processar uma reserva; {@code evento} é o evento a publicar (nulo se duplicado). */
public record ResultadoReserva(Status status, String motivo, EstoqueProcessadoEvent evento) {

    public enum Status {
        RESERVADO,
        INDISPONIVEL,
        DUPLICADO,
        /** V3b (rerodada, M4): já processado; o evento de saída foi reconstruído para ser publicado de novo. */
        REEMITIDO
    }

    public static ResultadoReserva reservado() {
        return new ResultadoReserva(Status.RESERVADO, null, null);
    }

    public static ResultadoReserva indisponivel(String motivo) {
        return new ResultadoReserva(Status.INDISPONIVEL, motivo, null);
    }

    public static ResultadoReserva duplicado() {
        return new ResultadoReserva(Status.DUPLICADO, null, null);
    }

    public static ResultadoReserva reemitido(EstoqueProcessadoEvent evento) {
        return new ResultadoReserva(Status.REEMITIDO, evento.motivo(), evento);
    }

    public ResultadoReserva comEvento(EstoqueProcessadoEvent evento) {
        return new ResultadoReserva(status, motivo, evento);
    }
}
