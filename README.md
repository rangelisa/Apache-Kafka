# Simulação de Vendas em E-commerce com Apache Kafka

Este projeto simula um sistema de vendas de um e-commerce utilizando **Apache Kafka**, com o objetivo de demonstrar o processamento de dados em **tempo real**, explorando conceitos de **produtor**, **consumidor**, **streaming** e **agregação de dados**.

O sistema é composto por:
- Um **produtor em Java**, responsável por gerar vendas simuladas utilizando a biblioteca **Faker**.
- Um **consumidor em Java (Kafka Streams)**, que processa as mensagens em tempo real, agrupando as vendas por produto e calculando o valor total correspondente.
- Apache Kafka como plataforma de mensageria.

---

## Tecnologias Utilizadas
- Java 17
- Apache Kafka 3.9.1
- Kafka Streams
- Java Faker
- Git e GitHub
- Windows + PowerShell

---

## Estrutura do Projeto
├── README.md
├── VendasProducer.java
├── VendasStreamsAggregator.java


---

## Descrição das Partes

### Parte 01 – Configuração do Kafka
- Instalação do Apache Kafka
- Inicialização do ZooKeeper
- Inicialização do broker Kafka
- Criação do tópico `vendas`

---

### Parte 02 – Produtor de Vendas (Java + Faker)
Foi desenvolvido um produtor em Java que gera dados simulados de vendas utilizando a biblioteca **Faker**, contendo:

- ID da ordem (identificador único)
- Documento do cliente (CPF)
- Lista de produtos com nome e quantidade
- Valor total da venda
- Data e hora da venda (formato `DD/MM/YYYY HH:MM:SS`)

As mensagens são enviadas continuamente ao tópico `vendas` no Kafka, simulando um fluxo real de vendas.

---

### Parte 03 – Consumidor e Processamento em Tempo Real
Foi desenvolvido um consumidor em Java utilizando **Kafka Streams**, responsável por:

- Ler mensagens do tópico `vendas`
- Processar os dados em tempo real
- Agrupar as vendas por produto
- Calcular o valor total de vendas por produto
- Exibir os resultados continuamente no console

---

## Execução (Passo a Passo)

### Pré-requisitos
- Java 17 instalado (`java -version`)
- Apache Kafka 3.9.1 extraído em:
C:\kafka\kafka_2.13-3.9.1

- Biblioteca Faker e dependências em:


C:\kafka\kafka_2.13-3.9.1\libs-extra


---

### 1) Iniciar o ZooKeeper
Abra um PowerShell e execute:
```powershell
cd C:\kafka\kafka_2.13-3.9.1
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties


Deixe a janela aberta.
2) Iniciar o Kafka

Abra outro PowerShell e execute:

cd C:\kafka\kafka_2.13-3.9.1
.\bin\windows\kafka-server-start.bat .\config\server.properties


Deixe a janela aberta.

3) Criar o tópico vendas

Abra outro PowerShell e execute:

cd C:\kafka\kafka_2.13-3.9.1
.\bin\windows\kafka-topics.bat --create --topic vendas --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1


Para verificar:

.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092

4) Compilar e executar o Produtor Java
cd C:\kafka\kafka_2.13-3.9.1
javac -cp ".\libs\*;.\libs-extra\*" VendasProducer.java
java  -cp ".;.\libs\*;.\libs-extra\*" VendasProducer


O produtor começará a enviar vendas continuamente.

5) Compilar e executar o Consumidor Java
cd C:\kafka\kafka_2.13-3.9.1
javac -cp ".\libs\*" VendasStreamsAggregator.java
java  -cp ".;.\libs\*" VendasStreamsAggregator


O console exibirá as agregações de vendas por produto em tempo real.

Encerramento

Para encerrar qualquer serviço ou aplicação, utilize:
CTRL + C
