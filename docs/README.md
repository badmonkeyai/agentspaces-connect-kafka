# agentspaces-connect-kafka documents

Written for: anyone who read the README and wants the rest of the story.

The README is short by design. Everything else lives here, one topic per document.

| Document | Written for | What it holds |
|---|---|---|
| [About](about.md) | anyone new to AgentSpaces | The shared definition of AgentSpaces and what this repository provides. |
| [Operations](operations.md) | agent developers who call the card | Every operation's parameters and answer, the views, and the error codes. |
| [Configuration](configuration.md) | Java developers who build a `KafkaConfig` | Every setting with its default, and the topic options. |
| [Security](security.md) | developers and operators | SASL_SSL, mTLS, where secrets come from, and the broker guard. |
| [Embedding the receiver](embedding.md) | developers who consume a topic in process | `KafkaReceiver`, its handler, pause and resume, and its counters. |
| [Building and testing](building.md) | contributors | The build, the embedded KRaft broker, and what each test proves. |
