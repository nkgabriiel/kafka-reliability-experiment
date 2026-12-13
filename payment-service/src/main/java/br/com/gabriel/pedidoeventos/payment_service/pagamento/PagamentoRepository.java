package br.com.gabriel.pedidoeventos.payment_service.pagamento;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface PagamentoRepository extends JpaRepository<Pagamento, UUID> {

    /** Rerodada (M4): o pagamento já gravado de um pedido, para reemitir o evento de saída. */
    Optional<Pagamento> findFirstByPedidoId(UUID pedidoId);
}
