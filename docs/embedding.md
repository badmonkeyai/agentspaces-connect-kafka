# Embedding the receiver

Written for: developers who consume a topic in their own process, without a card.

`KafkaReceiver` is the consumer the card uses. A host that must keep raw records in its own heap embeds it directly. For example, an intake that hashes device ids before anything leaves the process.

```java
KafkaConfig config = KafkaConfig.builder("sensors", "device-feed")
        .bootstrap("kafka-1.example.com:9093")
        .groupId("aspace-device-intake")
        .security(security)
        .topic(KafkaConfig.Topic.of("devices.live", KafkaFormat.JSON, KafkaConfig.Op.RECEIVE))
        .build();
BrokerGuard guard = BrokerGuard.privateNetworks(allowPrivate, "device-intake");   // the administrator's list, empty by default
try (KafkaReceiver receiver = new KafkaReceiver(config, guard)) {
    KafkaReceiver.Subscription live = receiver.subscribe("devices.live", record -> {
        JsonNode device = parse(record.value());      // throw KafkaFormat.Malformed to skip a record, counted
        rows.add(hash(device));
    });
    live.pause();     // returns once the consumer stopped fetching
    live.resume();    // continues from the committed offset
}
```

- `subscribe` runs the guard first: it checks the bootstrap, tells the guard the client threads' names, and describes the cluster to check the advertised brokers before the listener dials. A refusal throws `IllegalStateException` naming the rule. While the cluster does not answer, or a name does not resolve, the listener waits (`STOPPED`) and starts at the first probe round that passes. `reachability()` answers the probe's state; a refusal at a later round stops the listeners. See [Security](security.md).
- The handler runs on the listener's thread, named `aspace-kafka-<asset>-<topic>-...`. Offsets are committed after it returns for every record of a poll.
- A value over the topic's `maxValueBytes` never reaches the handler; it is counted in `skippedOversize`.
- A handler that throws `KafkaFormat.Malformed` skips its record, counted in `skippedMalformed`. Any other exception is retried three times, then counted in `failed` and sent to the topic's dead-letter topic when it names one.
- Past `maxPerSecond` the handler's thread waits for the budget, counted in `throttled`.
- `Subscription.counters()` answers the counts; `state()` answers `RUNNING`, `PAUSED` or `STOPPED`.
- To hold records while the handler cannot work, pause the subscription. A paused consumer fetches nothing and commits nothing.
