# Security

Written for: developers and operators who connect the card to a production cluster.

This page covers how the Kafka card authenticates to a cluster, protects its connections, and checks the brokers it reaches.

## Protocols

- `KafkaSecurity.scram(mechanism, user, password, trustPem)`: SASL_SSL with SCRAM-SHA-256 or SCRAM-SHA-512.
- `KafkaSecurity.oauth(tokenEndpoint, clientId, clientSecret, trustPem)`: SASL_SSL with OAUTHBEARER. The token endpoint must be https.
- `KafkaSecurity.mtls(keyAndChainPem, trustPem)`: TLS with a client certificate.
- `KafkaSecurity.plaintext()`: only with `plainForDevelopment()`, for a broker on this machine.

## Secrets

- Every secret is a `Supplier<char[]>`, read when a client is built and cleared after use. The settings never hold one.
- The client properties are built in code. Only the bootstrap, the client id, the group and the token endpoint come from settings.
- A SASL value with a quote, semicolon, backslash or control character is refused, so it cannot break out of the JAAS line.
- The JVM properties `org.apache.kafka.allowed.login.modules` and `org.apache.kafka.sasl.oauthbearer.allowed.urls` hold only the two login modules and the configured token endpoints (CVE-2025-27817, CVE-2025-27818).

## The broker guard

A connector requires a `BrokerGuard`. `KafkaAssetProvider` (the card) and a `KafkaReceiver` used on its own both run it:

- `checkBootstrap` runs before any client exists, and again, resolved anew, at every probe round (`probeEvery`, 10 s by default). A refusal builds no client: the card serves, and every operation but `status` answers `target-error` with `rule=guard`.
- `checkAdvertised` runs at a first probe round, on the starting thread, before any client dials an advertised broker, and again at every round. A refusal stops the clients.
- A name that does not resolve (`rule=unresolved`) is not a refusal. The round fails, the card says `unreachable` after three, and the clients start, or carry on, at the first round that passes. A DNS blip heals with no new config.
- `guardThreads` names the threads the clients dial from: `kafka-producer-network-thread | <clientId>`, `kafka-admin-client-thread | <clientId>-admin`, `aspace-kafka-<asset>-` (the listener containers), and `kafka-coordinator-heartbeat-thread | <group>`. The consumers use the classic group protocol, so no unnamed thread dials. A receiver used on its own names its own threads.
- `building` wraps the building of each client, which resolves the bootstrap on the calling thread.

The guards the library has:

- `BrokerGuard.loopbackOnly()` admits loopback brokers only: tests and development.
- `BrokerGuard.privateNetworks(allowPrivate, deployment)` is the rule for a cluster anywhere else. It admits public addresses. It admits a private network address (`10/8`, `172.16/12`, `192.168/16`, `100.64/10`, `fc00::/7`, also inside IPv6) only when `allowPrivate` lists the host's name or a range that holds the address. It refuses loopback, link-local, cloud metadata, multicast and reserved addresses whatever the list says. `allowPrivate` is empty by default, which refuses every private address. Each entry is a host name, an IP address or a CIDR range inside those private ranges, with no port; `0.0.0.0/0`, a public range or a loopback range is refused when the list is read. A host entry trusts that name's DNS answers; a range entry admits any address inside it, so list ranges when the brokers' DNS is not yours. Each refusal, and each private address it admits (once per host and address), goes to its `Audit` with the deployment; the default logs them.
- `BrokerGuard.any()` admits every broker; choose it only where the network decides what the clients reach.

A host can add its own checks around `BrokerGuard.PrivateNetworks` (`check`, `admits`): its own host allowlist, or a guard that judges each name lookup a client thread makes, which closes the window between two probe rounds.

## Who may call

The connector requires an `Authorizer`. The runtime asks it for `CONNECTOR_INVOKE` on `<asset>:<operation>` before the provider sees an invocation, and for `CONNECTOR_SERVE` before it advertises the card.
