# Examples

Small, runnable programs against a VayuMQ broker on `localhost:9092` (set `BOOTSTRAP=host:port`
for another address). Each is an unmodified Kafka client: nothing VayuMQ-specific is installed.

Start a broker first: `vayu start` or `docker run -p 9092:9092 vayumq`.

| Example | Run | What it shows |
|---|---|---|
| [`python/`](python/produce_consume.py) | `pip install confluent-kafka && python python/produce_consume.py` | produce 3 records with acks=all, read them back in a consumer group (librdkafka) |
| [`go/`](go/main.go) | `cd go && go run .` | the same with franz-go |
| [`node/`](node/produce_consume.js) | `npm install kafkajs && node node/produce_consume.js` | the same with kafkajs |
| [`java/`](java/ProduceConsume.java) | `java -cp "$KAFKA_HOME/libs/*" java/ProduceConsume.java` | the same with the official `kafka-clients` (any Kafka distribution's `libs/` works) |
| [`scheduled/`](scheduled/schedule.py) | `python scheduled/schedule.py` | scheduled delivery: send to `vayu.schedule`, the record lands in `reminders` 5 s later |
| [`share-jobs/`](share-jobs/Jobs.java) | `java -cp "$KAFKA_HOME/libs/*" share-jobs/Jobs.java` | a delayed job queue with retries: jobs scheduled through `vayu.schedule`, worked by a share group (KafkaShareConsumer, kafka-clients 4.1+) that accepts, retries (RELEASE) or rejects each job |
| [`cdc/`](cdc/run.sh) | `examples/cdc/run.sh` | built-in Postgres CDC: Postgres in Docker, `vayu cdc add`, Debezium-format change events |

The same clients, with many more checks, run in CI-style form in [`compat/`](../compat/).
