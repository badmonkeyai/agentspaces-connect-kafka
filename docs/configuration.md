# Configuration

Written for: Java developers who build a `KafkaConfig`.

`KafkaConfig.builder(cluster, asset)` builds the settings. Nothing in them holds a secret: `KafkaSecurity` reads its secrets from suppliers when a client is built.

## The card

| Setting | Default | Meaning |
|---|---|---|
| `bootstrap` | required | The bootstrap brokers, `host:port`. |
| `clientId` | `aspace-kafka-<asset>` | The client id. The producer's network thread carries it in its name. |
| `groupId` | `aspace-kafka-<asset>` | The consumer group. Use one per deployment; replicas of a deployment share it. |
| `replyTopic` | none | Where replies to `request` arrive. Required when a topic allows `request`. The connector never creates topics. |
| `maxReplyWait` | `PT10S` | The longest a request waits; at most `PT30S`. The runtime runs one operation at a time per replica, so the replica's other operations wait behind a request. |
| `sendWait` | `PT10S` | The longest an operation waits for the broker to take a record; at most `PT30S`, for the same reason. |
| `freshness` | `PT10M` | The lease of each received entry; at least 60 seconds. |
| `probeEvery` | `PT10S` | How often the cluster's reachability, its advertised brokers and the receive lag are checked. |
| `reconnectBackoffMax` | `PT60S` | The longest the clients back off between reconnects. They start at one second. |
| `recentLimit` | 100 | How many rows the `recent` view keeps per topic; at most 1,000. The view keeps the first 4,096 characters of a value and 1,024 of a key or of the headers, and names what it cut in `truncated`. The space's entry keeps the whole row. |
| `security` | required | See [Security](security.md). `plainForDevelopment()` sets PLAINTEXT for a broker on this machine. |

## Topics

`KafkaConfig.Topic.of(name, format, ops...)` names one topic. The ops are `SEND`, `REQUEST`, `RECEIVE` and `REPLY`.

| Option | Default | Meaning |
|---|---|---|
| `format` | `JSON` | `JSON` is parsed and written compact; `STRING` is strict UTF-8; `BYTES` is base64 in rows and parameters. No record header ever picks a class. |
| `offsetReset` | `LATEST` | Where a new group starts reading. |
| `maxValueBytes` | 256 KiB | The largest value sent or taken; at most 16 MiB. A larger received value is skipped and counted. The producer's `max.request.size` is the largest value of a send, request or reply topic plus 64 KiB (at least 1 MiB), and an operation's key and headers take at most 32 KiB. The broker's `message.max.bytes` (or the topic's `max.message.bytes`) must admit the value too. |
| `maxPerSecond` | 200 | The receive rate cap. Past it the listener waits for the budget, so the poll loop slows and no queue grows. |
| `autoStart` | false | Receive from the start, with no `receive` call. |
| `deadLetterTopic` | none | Where a record whose handler keeps failing goes, after three retries. |

## Retries

- The clients reconnect on their own backoff and never give up. Three failed probe rounds make the cluster `unreachable`, and the next answer makes it `running` again.
- The producer is idempotent with `acks=all` and a delivery timeout of two minutes.
- Each consumer has its own client id: `<clientId>-consumer-<topic>`, and `<clientId>-consumer-reply` for the reply container. The group uses the cooperative sticky assignor, so starting or stopping one receive topic moves only its own partitions.
- A received record whose handling throws is retried three times (1 s, then doubling), then counted as failed. A value that does not fit its format is skipped at once.
