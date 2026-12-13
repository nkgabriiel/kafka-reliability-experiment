package br.com.gabriel.pedidoeventos.stock_service.estoque;

import br.com.gabriel.pedidoeventos.stock_service.evento.EstoqueProcessadoEvent;
import br.com.gabriel.pedidoeventos.stock_service.evento.ItemReservaEvento;
import br.com.gabriel.pedidoeventos.stock_service.evento.StatusProcessamentoFinal;
import br.com.gabriel.pedidoeventos.stock_service.idempotencia.DeduplicadorEventos;
import br.com.gabriel.pedidoeventos.stock_service.kafka.EstoqueEventoProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class EstoqueService {

    private final EstoqueRepository estoqueRepository;
    private final DeduplicadorEventos deduplicador;
    private final EstoqueEventoProducer estoqueEventoProducer;
    private final ReservaRepository reservaRepository;

    // rerodada (M4 + M6): V3b, o evento repetido reemite o de saída, e a reserva é gravada por pedido;
    // desligado, o comportamento é o da V3
    @Value("${app.protecao.dedupe-reemite:false}")
    private boolean reemite;

    /**
     * Reserva o estoque de todos os itens ou de nenhum e, com a outbox ligada, grava o evento do
     * resultado,
     * tudo na mesma transação do registro do evento recebido. Não lança exceção quando falta
     * estoque: a falta é um resultado de negócio, e uma exceção desfaria também o registro do
     * evento como processado.
     */
    @Transactional
    public ResultadoReserva processarReserva(UUID eventId, UUID pedidoId, List<ItemReservaEvento> itens) {
        if (!deduplicador.registrarSeNovo(eventId)) {
            return reemite ? reemitir(eventId, pedidoId) : ResultadoReserva.duplicado();
        }

        ResultadoReserva resultado = reservar(pedidoId, itens);

        StatusProcessamentoFinal status = resultado.status() == ResultadoReserva.Status.RESERVADO
                ? StatusProcessamentoFinal.ESTOQUE_RESERVADO
                : StatusProcessamentoFinal.ESTOQUE_INDISPONIVEL;
        EstoqueProcessadoEvent saida = new EstoqueProcessadoEvent(
                reemite ? idDeSaida(eventId) : UUID.randomUUID(), pedidoId, status, resultado.motivo(), Instant.now());
        estoqueEventoProducer.registrarNaTransacao(saida);

        return resultado.comEvento(saida);
    }

    /**
     * V3b: reconstrói o evento de saída a partir da reserva gravada (M6), com o mesmo eventId da primeira
     * publicação; sem reserva registrada, a primeira vez foi estoque indisponível.
     */
    private ResultadoReserva reemitir(UUID eventId, UUID pedidoId) {
        boolean reservado = reservaRepository.existsByPedidoId(pedidoId);
        return ResultadoReserva.reemitido(new EstoqueProcessadoEvent(
                idDeSaida(eventId), pedidoId,
                reservado ? StatusProcessamentoFinal.ESTOQUE_RESERVADO : StatusProcessamentoFinal.ESTOQUE_INDISPONIVEL,
                reservado ? null : "Estoque indisponível (reemitido: sem reserva registrada para o pedido)",
                Instant.now()));
    }

    /** V3b: o eventId de saída deriva do de entrada, para a reemissão repetir o mesmo id. */
    private static UUID idDeSaida(UUID eventIdEntrada) {
        return UUID.nameUUIDFromBytes(("estoque:" + eventIdEntrada).getBytes(StandardCharsets.UTF_8));
    }

    private ResultadoReserva reservar(UUID pedidoId, List<ItemReservaEvento> itens) {
        Map<UUID, Integer> solicitado = new LinkedHashMap<>();
        for (ItemReservaEvento item : itens) {
            solicitado.merge(item.produtoId(), item.quantidade(), Integer::sum);
        }

        List<Estoque> estoques = new ArrayList<>();
        for (Map.Entry<UUID, Integer> pedido : solicitado.entrySet()) {
            Optional<Estoque> encontrado = estoqueRepository.findByProdutoId(pedido.getKey());
            if (encontrado.isEmpty()) {
                return ResultadoReserva.indisponivel(
                        "Produto %s não encontrado no estoque".formatted(pedido.getKey()));
            }
            Estoque estoque = encontrado.get();
            if (estoque.getQuantidadeDisponivel() < pedido.getValue()) {
                return ResultadoReserva.indisponivel(
                        "Estoque insuficiente para o produto %s (disponível: %d, solicitado: %d)"
                                .formatted(pedido.getKey(), estoque.getQuantidadeDisponivel(), pedido.getValue()));
            }
            estoques.add(estoque);
        }

        for (Estoque estoque : estoques) {
            estoque.setQuantidadeDisponivel(
                    estoque.getQuantidadeDisponivel() - solicitado.get(estoque.getProdutoId()));
            if (reemite) {
                reservaRepository.save(new Reserva(null, pedidoId, estoque.getProdutoId(),
                        solicitado.get(estoque.getProdutoId()), Instant.now()));
            }
        }
        return ResultadoReserva.reservado();
    }
}
