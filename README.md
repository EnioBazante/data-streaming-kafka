# Workshop Streaming Local

Pipeline de streaming local usando Kafka, Parquet e Iceberg com as camadas Bronze, Silver e Gold.
Dataset de aeroportos do OpenFlights.

---

## Producer

![Producer](PIcs/Producer.png)

Total de registros enviados ao topico airports_raw: 7698
Ultimo chunk enviado foi o de numero 16.

---

## Silver

![Silver](PIcs/Silver.png)

Total de aeroportos gravados na tabela local.silver.airports: 3079

O numero e menor que o total enviado pelo producer porque a Silver filtra
apenas registros com type igual a airport e remove duplicatas por airport_id.

---

## Gold

![Gold](PIcs/Gold.png)

Total de aeroportos brasileiros gravados na tabela local.gold.airports_br: 116

