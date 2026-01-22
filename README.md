\# Simulação de Vendas com Apache Kafka



Projeto desenvolvido para simular um sistema de vendas em e-commerce utilizando Apache Kafka.



\## Tecnologias utilizadas

\- Java 17

\- Apache Kafka 3.9.1

\- Kafka Streams

\- Java Faker

\- GitHub



\## Estrutura do projeto

\- `VendasProducer.java`: produtor em Java que gera dados de vendas utilizando Faker e envia para o Kafka.

\- `VendasStreamsAggregator.java`: consumidor em Java (Kafka Streams) que processa as mensagens em tempo real, agrupando vendas por produto.

\- `prints/`: evidências de execução do sistema.



\## Funcionalidades

\- Geração de vendas simuladas com CPF, produtos, valor total e data/hora.

\- Envio contínuo de eventos para o Kafka.

\- Processamento e agregação em tempo real por produto.

\- Exibição dos resultados no console.



\## Execução

1\. Iniciar ZooKeeper

2\. Iniciar Kafka

3\. Criar o tópico `vendas`

4\. Executar o produtor Java

5\. Executar o consumidor Java



\## Autor

Aluno(a): (SEU NOME)



