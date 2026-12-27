# Contributing to agentspaces-connect-kafka

Thank you for your interest in contributing. agentspaces-connect-kafka is an Apache 2.0 project from Bad Monkey, Inc., and everything in this repository stays Apache 2.0.

This repository holds one library: an AgentSpaces connector that publishes an Apache Kafka cluster as an AssetCard, with send, request and reply (through Spring's `ReplyingKafkaTemplate`), receive into a space, pause, resume and status. It builds on Spring for Apache Kafka and `agentspaces-connect-core`.

## Before you start

- **Questions and ideas** are welcome as GitHub issues.
- **Security issues** must not be filed as public issues. See [SECURITY.md](SECURITY.md) for private reporting.
- **Code of conduct:** by participating you agree to the [Code of Conduct](CODE_OF_CONDUCT.md).

## Architectural rules

- **Use the public connector seams only.** The library builds on `agentspaces-connect-core`'s AssetProvider and card records. It adds no wire records, card fields or kinds, and imports no internal peering, transport or wire packages.
- **No secrets in settings.** Every secret is a supplier read when a client is built. Client properties are built in code; never accept raw Kafka properties from settings.
- **Every broker passes the broker guard.** New code that opens a producer, consumer or admin client goes through `BrokerGuard`, at the bootstrap and at every probe.
- **Let the Spring Boot BOM manage Spring for Apache Kafka and the Kafka client.** Do not pin their versions in this project.
- **Neutral names.** Keep sources, tests and docs in neutral domains (orders, shipments, inventory).

## Building and testing

```bash
mvn verify
```

The tests start Spring's embedded KRaft broker in the JVM, so no Docker and no external Kafka are needed. Every change should include a test that proves the behaviour against that broker. Tests wait on the broker's own signals or latches, never on fixed sleeps.

`node tools/docs-lint.mjs .` checks the README's shape and the docs index; CI runs it on every pull request.

## Commits

Sign off your commits (DCO): `git commit -s`.
