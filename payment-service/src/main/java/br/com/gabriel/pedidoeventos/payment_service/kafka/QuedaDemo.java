package br.com.gabriel.pedidoeventos.payment_service.kafka;

import br.com.gabriel.pedidoeventos.payment_service.evento.PedidoCriadoEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Rerodada (M3): queda do processo num ponto exato do processamento, sem a janela alargada por atraso. Desligada por
 * padrão (APP_DEMO_CRASH_PONTO vazio). No ponto configurado, se o pedido contém o produto gatilho e ainda não existe o
 * marcador /tmp/crash-&lt;pedidoId&gt;, cria o marcador e derruba a JVM com halt(1), sem shutdown nem ack. O marcador
 * sobrevive ao docker start (o contêiner não é recriado), então a reentrega do mesmo pedido não derruba de novo.
 * Antes do ack, o envio ao Kafka (assíncrono) é esvaziado antes da queda: o ponto é "depois da publicação", e sem
 * isso o evento ainda no buffer do producer se perderia junto com o processo.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class QuedaDemo {

    public static final String ANTES_DO_ACK = "antes_do_ack";
    public static final String ANTES_DA_PUBLICACAO = "antes_da_publicacao";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.demo.crash-ponto:}")
    private String ponto;

    @Value("${app.demo.crash-produto:}")
    private String produto;

    public void talvez(String pontoAtual, PedidoCriadoEvent evento) {
        if (ponto.isBlank() || produto.isBlank() || !ponto.equals(pontoAtual)
                || evento.itens().stream().noneMatch(item -> item.produtoId().toString().equals(produto))) {
            return;
        }
        Path marcador = Path.of("/tmp/crash-" + evento.pedidoId());
        try {
            Files.createFile(marcador);
        } catch (IOException e) {
            return;     // já existe: é a reentrega do pedido que derrubou o serviço
        }
        if (ANTES_DO_ACK.equals(pontoAtual)) {
            kafkaTemplate.flush();
        }
        log.error("Queda simulada ({}): halt(1) no pedido {}", pontoAtual, evento.pedidoId());
        Runtime.getRuntime().halt(1);
    }
}
