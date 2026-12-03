# Tiffin Kitchen with Apache Kafka (Spring Boot 4.2)

A small Backend Badi project: the **counter** publishes tiffin orders to a **Kafka topic**; the **kitchen** (a Kafka consumer group) reads them and shows them on a board, with the **partition and offset** each order came from.

Same tiffin story as the RabbitMQ video(https://youtu.be/zhW7eKbcXTg), now with Kafka.

```
POST /api/orders ──► OrderProducer ──KafkaTemplate (key = customer)──► topic "tiffin.orders" (3 partitions)
                                                                              │
GET /api/kitchen/board ◄── KitchenBoard ◄── @KafkaListener (group "kitchen") ◄┘
```

| | |
|---|---|
| Spring Boot | 4.2.0 |
| Java | 25 |
| Messaging | `spring-boot-starter-kafka`: `KafkaTemplate`, `@KafkaListener`, `NewTopic` |
| JSON | `JacksonJsonSerializer` / `JacksonJsonDeserializer` (Jackson 3) |
| Broker | Apache Kafka 4.3.1, single node, KRaft mode (Docker Compose) |

## Run

Requirements: JDK 25, Docker.

```bash
docker compose up -d                  # Kafka on localhost:9092
mvn spring-boot:run                   # or run KitchenApplication in IntelliJ
```

Place orders:
```bash
curl -s -X POST http://localhost:8080/api/orders -H "Content-Type: application/json" \
  -d '{"customerName":"Ravi","item":"Masala Dosa","quantity":2}'
curl -s -X POST http://localhost:8080/api/orders -H "Content-Type: application/json" \
  -d '{"customerName":"Sita","item":"Idli","quantity":3}'
curl -s http://localhost:8080/api/kitchen/board
```
Every ticket shows `partition` and `offset`. All orders of one customer land in the same partition (the message key is the customer name).

**Windows PowerShell:** use `curl.exe`, and send the JSON from a file with `--data "@order.json"`, or use Postman.

| Endpoint | |
|---|---|
| `POST /api/orders` | Place an order → **202 Accepted** (cooking happens asynchronously) |
| `GET /api/kitchen/board` | All tickets with partition + offset |
| `GET /api/kitchen/board/{orderId}` | One ticket, or 404 |
| `GET /actuator/health` | App health |

Look inside Kafka:
```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic tiffin.orders
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group kitchen
```

## Tests

```bash
mvn clean verify
```
- `KitchenFlowIntegrationTest`: real Kafka inside the test with `@EmbeddedKafka` (no Docker): end-to-end flow + "same key → same partition" (2 tests)
- `OrderControllerTest`: web layer with MockMvc (3 tests)
- `KitchenListenerTest`: plain unit test (1 test)

Stop Kafka: `docker compose down`.
