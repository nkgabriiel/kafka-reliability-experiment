package br.com.gabriel.pedidoeventos.stock_service.estoque;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;
import java.util.UUID;

/**
 * Rerodada (M6): a reserva de estoque de cada pedido, gravada na mesma transação da baixa. Só é gravada com a
 * V3b (profile dedupe-reemite), que precisa dela para reemitir o resultado da reserva.
 */
@Entity
@Table(name = "reserva")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Reserva {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(nullable = false)
    private UUID pedidoId;

    @Column(nullable = false)
    private UUID produtoId;

    @Column(nullable = false)
    private Integer quantidade;

    @Column(nullable = false)
    private Instant criadoEm;
}
