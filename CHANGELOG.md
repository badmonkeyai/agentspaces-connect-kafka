# Changelog

All notable changes to agentspaces-connect-kafka are listed here. The project follows the AgentSpaces version.

## 0.8.0 (unreleased)

First release.

- A Kafka cluster as an AssetCard: `send`, `request` (request and reply through Spring's `ReplyingKafkaTemplate`, with a timeout), `reply` (answer a request that arrives over Kafka), `receive` (a topic into a space as leased entries), `pause`, `resume` and `status`, with `status` and `recent` views.
- JSON, string and byte formats, chosen per topic; topics allow-listed per operation.
- SASL_SSL with SCRAM or OAUTHBEARER, and mutual TLS, with secrets read from suppliers, never from settings.
- The broker guard: the bootstrap and the advertised brokers are checked before a client dials them, and again, resolved anew, at every probe; a name that does not resolve is a failed round, not a refusal. `BrokerGuard.privateNetworks` admits public brokers and the private hosts or ranges an administrator lists (`allowPrivate`, empty by default), and audits each refusal and each private address it admits.
- Built on Spring for Apache Kafka 4.2 and the Kafka 4.4 client, as managed by Spring Boot 4.2.
- Offsets are committed only for records a handler took: a subscription closed in the middle of a poll leaves the rest uncommitted for the group's next reader.
- Each consumer has its own client id, and the group rebalances with the cooperative sticky assignor.
- `maxReplyWait` and `sendWait` are 10 seconds by default and 30 at most; the producer's `max.request.size` follows the largest send, request or reply value; the `recent` view keeps a few KiB of each value (at most 1,000 rows per topic); a topic row counts `idle` polls.
- Known limit: `receive` writes into the space best effort; a write the connector runtime drops is logged, not retried.
- Known limit: the connector runtime runs one operation at a time per replica, so a request waiting for its reply holds the replica's other operations for up to `maxReplyWait`.
