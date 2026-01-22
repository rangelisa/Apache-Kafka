import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import com.github.javafaker.Faker;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

public class VendasProducer {

    private static final String TOPIC = "vendas";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    private static final Faker faker = new Faker(new Locale("pt", "BR"));
    private static final Random random = new Random();

    private static final String[] PRODUTOS = {
            "Tênis", "Meia", "Camiseta", "Calça", "Boné", "Jaqueta", "Relógio", "Mochila"
    };

    private static final double[] PRECOS = {
            19.90, 29.90, 49.90, 79.90, 129.90, 199.90, 299.90
    };

    public static void main(String[] args) throws Exception {

        Properties props = new Properties();
        props.put("bootstrap.servers", BOOTSTRAP_SERVERS);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("acks", "all");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        long orderId = 1;

        System.out.println("Produtor Java com Faker iniciado...");

        while (true) {
            String vendaJson = gerarVendaJson(orderId);

            ProducerRecord<String, String> record =
                    new ProducerRecord<>(TOPIC, String.valueOf(orderId), vendaJson);

            producer.send(record);
            producer.flush();

            System.out.println("Enviado: " + vendaJson);

            orderId++;
            Thread.sleep(1000); // 1 venda por segundo
        }
    }

    private static String gerarVendaJson(long orderId) {

        String cpf = gerarCpfComFaker();
        List<ItemProduto> itens = gerarProdutos();

        double total = calcularTotal(itens);

        String dataHora = LocalDateTime.now()
                .format(DateTimeFormatter.ofPattern("dd/MM/yyyy HH:mm:ss"));

        StringBuilder produtosJson = new StringBuilder();
        for (int i = 0; i < itens.size(); i++) {
            ItemProduto p = itens.get(i);
            produtosJson.append("{\"nome\":\"")
                    .append(p.nome)
                    .append("\",\"quantidade\":")
                    .append(p.quantidade)
                    .append("}");
            if (i < itens.size() - 1) {
                produtosJson.append(",");
            }
        }

        return "{"
                + "\"id_ordem\":" + orderId + ","
                + "\"documento_cliente\":\"" + cpf + "\","
                + "\"produtos_comprados\":[" + produtosJson + "],"
                + "\"valor_total_venda\":" + String.format(Locale.US, "%.2f", total) + ","
                + "\"data_hora_venda\":\"" + dataHora + "\""
                + "}";
    }

   
    private static String gerarCpfComFaker() {
       
        String digits = faker.number().digits(11);
                return formatarCpf(digits);
    }

    private static String formatarCpf(String digits11) {
        // garante 11 dígitos
        String d = digits11.replaceAll("\\D", "");
        if (d.length() < 11) {
            d = String.format("%011d", Long.parseLong(d));
        } else if (d.length() > 11) {
            d = d.substring(0, 11);
        }
        return d.substring(0, 3) + "." + d.substring(3, 6) + "." + d.substring(6, 9) + "-" + d.substring(9, 11);
    }

    private static List<ItemProduto> gerarProdutos() {
        int qtdItens = 1 + random.nextInt(4); // 1 a 4 produtos diferentes

        List<ItemProduto> lista = new ArrayList<>();
        Set<Integer> usados = new HashSet<>();

        for (int i = 0; i < qtdItens; i++) {
            int idx;
            do {
                idx = random.nextInt(PRODUTOS.length);
            } while (usados.contains(idx));

            usados.add(idx);

            int quantidade = 1 + random.nextInt(5);
            lista.add(new ItemProduto(PRODUTOS[idx], quantidade));
        }
        return lista;
    }

    private static double calcularTotal(List<ItemProduto> itens) {
        double total = 0.0;
        for (ItemProduto item : itens) {
            double preco = PRECOS[random.nextInt(PRECOS.length)];
            total += preco * item.quantidade;
        }
        return Math.round(total * 100.0) / 100.0;
    }

    private static class ItemProduto {
        String nome;
        int quantidade;

        ItemProduto(String nome, int quantidade) {
            this.nome = nome;
            this.quantidade = quantidade;
        }
    }
}
