# Security policy

agentspaces-connect-kafka connects an AgentSpaces peer to an Apache Kafka cluster and publishes it as an AssetCard. It adds no wire protocol behaviour of its own: it inherits the signed, self-certifying peer and warrant security model of AgentSpaces core.

## Reporting a vulnerability

Please report suspected vulnerabilities **privately** through GitHub Security Advisories or by email to `oss [at] badmonkey.ai`.

Do not open public issues for suspected vulnerabilities, and do not disclose exploit details before a fix is released. We acknowledge reports within five business days and coordinate disclosure with reporters.

## Security guarantees in scope

- Secrets are never held in settings: each is a supplier read when a client is built and cleared after use, and never written to logs, status or the card.
- Client properties are built in code; a SASL value that could break out of the JAAS line is refused.
- Every broker address passes the broker guard before a client is built and again at every probe, so a cluster cannot redirect the connector to an address the guard refuses.
- Each operation (send, request, reply, receive, pause, resume) is named on the card, so the group's warrants or the operator's grants decide who may call it; `status` is open.
- Topics are allow-listed per operation; an operation on another topic is refused.

See [docs/security.md](docs/security.md) for the protocols (SASL_SSL with SCRAM or OAUTHBEARER, mutual TLS) and the broker guard.

## Supported versions

During `0.x`, only the latest minor release receives security fixes.
