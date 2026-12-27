# Building and testing

Written for: contributors to agentspaces-connect-kafka.

```bash
mvn -o install         # from this folder, once spring-kafka and the Kafka server jars are in ~/.m2
mvn test               # the module tests
node tools/docs-lint.mjs
```

The tests run on spring-kafka-test's `EmbeddedKafkaKraftBroker`: a KRaft broker in the test JVM on free ports, with no Docker. Each test class starts one broker. Waits are measured with `agentspaces-test-measure` and name what they wait for.

| Test | Proves |
|---|---|
| `KafkaAssetProviderTest` | `send` with headers and the invocation id; `request` with an echo, a timeout and a late reply counted; `receive`, `pause` and `resume` with lag; JSON, string and bytes round trips, with type headers ignored; allowlists; `reply` to a request that started in Kafka; oversize and malformed records skipped while the partition moves. |
| `KafkaReceiverTest` | Offsets commit only after the handler returns; past the rate cap the listener waits for the budget. |
| `KafkaReachabilityTest` | A broker down is `unreachable`, then `running` once it answers, with no restart; a refused bootstrap opens no socket; a refused advertised broker stops the clients. |
| `KafkaConnectorTest` | Received records become `AssetChange` entries through the connector runtime; an operation the authorizer refuses never reaches the provider. |
| `KafkaSettingsTest` | Settings checks, client properties built in code, secrets from suppliers, and strict formats. |
