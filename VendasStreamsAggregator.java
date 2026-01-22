import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class VendasStreamsAggregator {

    private static final String TOPIC = "vendas";
    private static final String BOOTSTRAP = "localhost:9092";

    // Regex simples para extrair campo numérico e nomes dos produtos
    private static final Pattern TOTAL_PATTERN =
            Pattern.compile("\"valor_total_venda\"\\s*:\\s*([0-9]+(?:\\.[0-9]+)?)");

    private static final Pattern PRODUTO_NOME_PATTERN =
            Pattern.compile("\"nome\"\\s*:\\s*\"([^\"]+)\"");

    public static void main(String[] args) throws Exception {


        String stateDir = "C:\\kafka\\streams-state";
        Files.createDirectories(Path.of(stateDir));

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "vendas-agg-produto-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> vendasStream = builder.stream(TOPIC);

        // Transformar cada venda em vários registros: (produto -> valor_total_venda)
        KStream<String, Double> produtoValor = vendasStream.flatMap((key, value) -> {
            double total = extrairTotal(value);
            List<String> produtos = extrairProdutos(value);

            List<KeyValue<String, Double>> out = new ArrayList<>();
            for (String p : produtos) {
                out.add(KeyValue.pair(p, total));
            }
            return out;
        });

        // Agrupar por produto e somar
        KTable<String, Double> totalPorProduto = produtoValor
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
                .reduce(Double::sum);

        // Imprimir atualizações no console em "tempo real"
        totalPorProduto.toStream().foreach((produto, total) -> {
            System.out.printf("AGREGADO | Produto: %-10s | Total (R$): %.2f%n", produto, total);
        });

        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nEncerrando Streams...");
            streams.close(Duration.ofSeconds(5));
        }));

        streams.start();
        System.out.println("Consumer Java (Kafka Streams) rodando. Agregando por produto...");
    }

    private static double extrairTotal(String json) {
        Matcher m = TOTAL_PATTERN.matcher(json);
        if (m.find()) {
            return Double.parseDouble(m.group(1));
        }
        return 0.0;
    }

    private static List<String> extrairProdutos(String json) {
        List<String> nomes = new ArrayList<>();
        Matcher m = PRODUTO_NOME_PATTERN.matcher(json);
        while (m.find()) {
            nomes.add(m.group(1));
        }
        // remove duplicados mantendo ordem
        return new ArrayList<>(new LinkedHashSet<>(nomes));
    }
}
