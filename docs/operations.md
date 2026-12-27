# Operations

Written for: agent developers who call the Kafka card.

The card's uri is `kafka://<cluster>/<asset>`. Its `invoke-ops` are `pause`, `receive`, `reply`, `request`, `resume`, `send` and `status`. Every operation but `status` writes (`effects.<op>` is `write`). An operation on a topic that is not on its allowlist answers `refused-scope` with `rule=topic`.

## send

- **Parameters:** `topic`, `value`, and optionally `key`, `headers` (a JSON object of strings) and `format` (the topic's by default).
- **Answer:** `topic`, `partition`, `offset`, `timestamp`.
- Every record the card writes carries the header `aspace-invocation-id`, so a consumer can drop a duplicate after a retry.
- A value that does not fit its format, or is over the topic's `maxValueBytes`, answers `bad-params`, as does a key and headers over 32 KiB together.

## request

- **Parameters:** as `send`, plus `timeout` (ISO-8601, capped at `maxReplyWait`).
- **Answer:** the reply's `value`, `key`, `headers`, `topic`, `partition`, `offset` and `correlation`.
- The request goes through Spring's `ReplyingKafkaTemplate`, with Spring's random correlation id and the reply topic header set to the card's `replyTopic`.
- No reply in time answers `timeout` with `rule=reply`. A reply that arrives later is counted in `replies-late` and dropped.
- A retry under a new invocation sends again, so a responder must tolerate a duplicate; the `aspace-invocation-id` header lets it drop one.
- The connector runtime runs one operation at a time per replica. While a request waits for its reply, the replica's other operations wait behind it, for up to `maxReplyWait` (10 seconds by default, 30 at most). Keep `timeout` short, and run more replicas for more requests at once.

## reply

- **Parameters:** `topic` (the request's reply topic), `correlation` (base64), `value`, and optionally `partition`, `key`, `headers`, `format`.
- A received request's row carries `replyTopic`, `correlation` and, when the requester named one, `replyPartition`: pass them back as `topic`, `correlation` and `partition`.
- The reply topic must allow `reply` in the card's settings.

## receive, pause and resume

- `receive` with a `topic` starts the topic's listener, or confirms it runs. It answers `state`, `topic`, `asset`, `space` and `groupId`. A topic marked `autoStart` starts with the card.
- Each record becomes one `AssetChange` entry: the asset is the card's, the key is `<topic>/<partition>/<offset>`, the op is `upsert`, and the lease is the card's freshness. The lease is the retention.
- The row holds `topic`, `partition`, `offset`, `timestamp`, `key`, `format`, `value` and `headers`.
- Delivery from Kafka to the card is at least once. Delivery into the space is best effort: the connector runtime logs and drops a write that fails.
- Offsets are committed only for records the card handled. When the card stops or takes new settings in the middle of a poll, the rest of the poll is not committed, and the group's next reader gets it.
- `pause` and `resume` take a `topic`, or act on every receive topic. `pause` returns once the consumer stopped fetching; `resume` continues from the committed offset.

## status and the views

- `status` answers `cluster` (`running`, `unreachable`, `refused` or `starting`), `lastError`, and `topics`, a JSON array with one row per topic.
- A topic row holds `state`, `lag`, `sent`, `received`, `skipped-oversize`, `skipped-malformed`, `retried`, `failed`, `throttled`, `idle`, `replies-late` and `lastError`. `idle` counts the poll intervals in which the consumer polled and got nothing, caught up or paused: it shows the consumer is alive, and that a paused one fetches nothing.
- The query view `status` answers the same rows. The view `recent` takes `topic` and `limit` and answers the newest received rows, kept per topic up to `recentLimit` and for at most the freshness. It keeps the first 4,096 characters of a value and 1,024 of a key or of the headers, and names the fields it cut in `truncated`.

## Error codes

| Code | When |
|---|---|
| `refused-scope` | The topic is not on the operation's allowlist (`rule=topic`). |
| `bad-params` | A missing topic, an unknown parameter, a value that does not fit its format, or a value over the size limit. |
| `timeout` | No reply in time (`rule=reply`), or the broker did not take the record within `sendWait` (`rule=send`). |
| `target-error` | The cluster is unreachable or refused the record (`rule=broker`), or the broker guard refused it (`rule=guard`). |
