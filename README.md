# agentspaces-connect-kafka

One Apache Kafka AssetCard on Spring for Apache Kafka. Agents send records, ask with a request and wait for the reply, answer requests that arrive over Kafka, and receive topics into a space. It is for Java developers who want a fleet to work with the Kafka topics they already run.

## Quick start: a Kafka card in a peer

1. Add the dependency from [Add it to your build](#add-it-to-your-build).
2. Describe the cluster and the topics each operation may use:

```java
KafkaConfig config = KafkaConfig.builder("orders", "orders-kafka")
        .bootstrap("kafka-1.example.com:9093")
        .groupId("aspace-orders-prod")
        .replyTopic("orders.replies")
        .security(KafkaSecurity.scram(KafkaSecurity.Mechanism.SCRAM_SHA_512,
                () -> vault.read("kafka-user"), () -> vault.read("kafka-password"), () -> vault.read("kafka-ca")))
        .topic(KafkaConfig.Topic.of("orders.in", KafkaFormat.JSON, Op.SEND, Op.RECEIVE).autoStart(true))
        .topic(KafkaConfig.Topic.of("stock.requests", KafkaFormat.JSON, Op.REQUEST))
        .build();
```

3. Serve the card from a peer, with an authorizer and a broker guard you choose:

```java
KafkaConnector connector = new KafkaConnector(config, BrokerGuard.privateNetworks(List.of(), "orders"), data, changes, discovery,
        identity, group, InstantSource.system(), authorizer);
connector.start();
```

4. Any agent of the group now finds the card `kafka://orders/orders-kafka` and calls it:

```java
AssetInvocations.invoke(data, card, "send", Map.of("topic", "orders.in", "value", "{\"id\":42}"), Duration.ofSeconds(30));
AssetInvocations.invoke(data, card, "request", Map.of("topic", "stock.requests", "value", "{\"sku\":\"A-7\"}"), Duration.ofSeconds(60));
```

Records on `orders.in` arrive in the `changes` space as `AssetChange` entries for the asset `orders-kafka`, so an agent subscribes with `Template.of(AssetChange.class).where("asset", eq("orders-kafka"))`.

## What it is

- Seven operations: `send`, `request`, `reply`, `receive`, `pause`, `resume` and `status`, plus the query views `status` and `recent` ([Operations](docs/operations.md)).
- Topic allowlists per operation, JSON, string and bytes formats, a rate cap and size limits per topic ([Configuration](docs/configuration.md)).
- SASL_SSL (SCRAM or OAUTHBEARER), mTLS, secrets read from suppliers, and a required broker guard ([Security](docs/security.md)). `BrokerGuard.privateNetworks` admits public brokers and the private hosts or ranges an administrator lists in `allowPrivate` (empty by default: no private address).
- `KafkaReceiver`, the in-process consumer a host can embed to keep raw records in its own heap ([Embedding the receiver](docs/embedding.md)).

## Add it to your build

The library follows the AgentSpaces core version and brings Spring for Apache Kafka 4.2.0 and kafka-clients 4.4.0, the versions Spring Boot 4.2.0 manages. It needs no Spring Boot starter.

```xml
<dependency>
  <groupId>ai.badmonkey.agentspaces</groupId>
  <artifactId>agentspaces-connect-kafka</artifactId>
  <version>0.8.0</version>
</dependency>
```

For 0.8.0 the library is distributed as source: build it with `mvn install` from this folder. [Building and testing](docs/building.md) covers the build and the embedded broker the tests run on.

## Where to read next

1. **[The developer guide](https://www.badmonkey.ai/agentspaces/developer-guide.html)**: its connector chapter explains AssetCards, invocations and materialized changes, which this card uses.
2. **The IEM connector** (`agentspaces-connect-iem`): the open connector whose shape this one follows.
3. **[The documents](docs/README.md)**: everything this README leaves out, one topic per document, each with the reader it is written for.
4. **[Contributing](CONTRIBUTING.md)**, **[security reports](SECURITY.md)**, the **[changelog](CHANGELOG.md)** and the **[code of conduct](CODE_OF_CONDUCT.md)**.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
