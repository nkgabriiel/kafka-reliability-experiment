package br.com.gabriel.pedidoeventos.stock_service.estoque;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface ReservaRepository extends JpaRepository<Reserva, UUID> {
    boolean existsByPedidoId(UUID pedidoId);
}
