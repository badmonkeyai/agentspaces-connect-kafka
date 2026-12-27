/*
 * Copyright 2026 Bad Monkey, Inc.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and limitations under the License.
 */
package ai.badmonkey.agentspaces.connect.kafka;

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.MaterializingAssetProvider;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * The Kafka card's provider (srad/agentspaces-connect-kafka.md §3.2 to §3.5): the operations {@code send},
 * {@code request}, {@code reply}, {@code receive}, {@code pause}, {@code resume} and {@code status}, and the query views
 * {@code status} and {@code recent}. Received records go to the runtime's sink as {@code AssetChange}s keyed
 * {@code <topic>/<partition>/<offset>}, which the runtime leases for the card's freshness; delivery into the space is
 * best effort (the runtime logs and drops a failed write).
 */
public final class KafkaAssetProvider implements MaterializingAssetProvider {

    /** The card's operations. */
    public static final List<String> OPERATIONS = List.of("pause", "receive", "reply", "request", "resume", "send",
            "status");
    /** The operations that write or change what the connector does; {@code status} only reads. */
    public static final Set<String> WRITES = Set.of("pause", "receive", "reply", "request", "resume", "send");
    private static final Set<String> SEND_PARAMS = Set.of("topic", "key", "value", "headers", "format");
    private static final Set<String> REPLY_PARAMS = Set.of("topic", "key", "value", "headers", "format", "correlation",
            "partition");
    private static final System.Logger LOG = System.getLogger(KafkaAssetProvider.class.getName());

    private final KafkaConfig config;
    private final BrokerGuard guard;
    private final String replyGroup;
    private final String space;
    private final InstantSource clock;
    private final Map<String, TopicCounters> counters = new ConcurrentHashMap<>();
    private final Map<String, Deque<Recent>> recent = new ConcurrentHashMap<>();
    private volatile DefaultKafkaProducerFactory<String, byte[]> producers;
    private volatile KafkaTemplate<String, byte[]> template;
    private volatile KafkaRequester requester;
    private volatile KafkaReceiver receiver;
    private volatile ClusterWatch watch;
    private volatile Consumer<Change> sink;
    private volatile String refused = "";
    private volatile boolean started;
    private volatile boolean closed;

    private record Recent(Instant at, Map<String, String> row) {
    }

    /** One topic's counters. */
    static final class TopicCounters {
        final AtomicLong sent = new AtomicLong();
        final AtomicLong repliesLate = new AtomicLong();
        volatile String lastError = "";
    }

    /**
     * @param config     the card's settings
     * @param guard      the broker guard
     * @param replyGroup this replica's reply group ({@code <groupId>-reply-<replica>})
     * @param space      the name of the space received records are written to, for {@code receive}'s answer
     * @param clock      the time source
     */
    public KafkaAssetProvider(KafkaConfig config, BrokerGuard guard, String replyGroup, String space,
                              InstantSource clock) {
        this.config = Objects.requireNonNull(config, "config");
        this.guard = Objects.requireNonNull(guard, "an explicit broker guard is required");
        this.replyGroup = Objects.requireNonNull(replyGroup, "replyGroup");
        this.space = space == null ? "" : space;
        this.clock = Objects.requireNonNull(clock, "clock");
        config.topics().keySet().forEach(t -> counters.put(t, new TopicCounters()));
    }

    public KafkaConfig config() {
        return config;
    }

    /**
     * Checks the bootstrap, then runs the first probe round on this thread: the cluster is described through the
     * bootstrap and the brokers it advertises are checked before any client dials them. Only then are the producer, the
     * reply container and the receive topics started ({@link #startClients}). A refused bootstrap or advertised broker
     * builds no client: the card serves and answers {@code refused} until a new config. A broker that does not answer,
     * or a name that does not resolve, fails nothing: the probe keeps asking on its cadence, {@code status} says
     * {@code unreachable}, and the clients start at the first round that passes.
     */
    public synchronized void start() {
        if (started || closed) {
            throw new IllegalStateException("provider already started or closed");
        }
        started = true;
        try {
            guard.checkBootstrap(config.bootstrap());
        } catch (BrokerGuard.Refused r) {
            if (!"unresolved".equals(r.rule())) {
                refused = "the bootstrap was refused (" + r.rule() + "): " + r.getMessage();
                LOG.log(System.Logger.Level.WARNING, "kafka card {0}: {1}", config.asset(), refused);
                return;
            }
            LOG.log(System.Logger.Level.WARNING, "kafka card {0}: {1}; the probe asks again every {2}", config.asset(),
                    r.getMessage(), config.probeEvery());
        }
        Set<String> threads = new java.util.LinkedHashSet<>();
        threads.add(KafkaClients.producerThread(config));
        threads.add(KafkaClients.adminThread(config));
        threads.add(KafkaClients.CONTAINER_THREAD + config.asset() + "-");
        threads.add(KafkaClients.heartbeatThread(config.groupId()));
        threads.add(KafkaClients.heartbeatThread(replyGroup));
        if (config.security().mechanism() == KafkaSecurity.Mechanism.OAUTHBEARER) {
            threads.add(KafkaClients.RELOGIN_THREAD);
        }
        guard.guardThreads(Set.copyOf(threads));
        ClusterWatch w = new ClusterWatch(config, guard, this::receiving, this::stopClients);
        watch = w;
        w.whenChecked(this::startClients);
        w.probe();   // the first round, here: no client dials an advertised broker the guard has not seen
        w.start();
    }

    /** Builds the clients once a probe round has checked the advertised brokers; later rounds find them built. */
    private synchronized void startClients() {
        if (closed || !refused.isEmpty() || receiver != null) {
            return;
        }
        producers = new DefaultKafkaProducerFactory<>(KafkaClients.producer(config));
        template = new KafkaTemplate<>(producers);
        if (!config.replyTopic().isEmpty()) {
            requester = new KafkaRequester(config, producers, replyGroup, guard);
            requester.start();
        }
        receiver = new KafkaReceiver(config, guard, watch).deadLetters(template);
        if (sink != null) {
            autoStart();
        }
    }

    private void autoStart() {
        for (KafkaConfig.Topic t : config.topics().values()) {
            if (t.autoStart() && refused.isEmpty() && receiver != null) {
                receive(t.name());
            }
        }
    }

    private void stopClients(String why) {
        refused = why;
        LOG.log(System.Logger.Level.WARNING, "kafka card {0}: {1}; its clients stop", config.asset(), why);
        closeClients();
    }

    @Override
    public List<AssetCard> describeAssets(GroupId group, PeerId issuer, Instant now) {
        return List.of(KafkaCard.of(config, group, issuer, now));
    }

    @Override
    public AutoCloseable materialize(Consumer<Change> sink) {
        this.sink = Objects.requireNonNull(sink, "sink");
        synchronized (this) {
            autoStart();   // with no clients yet, the first round that passes starts them
        }
        return () -> {
            // the listeners stop first, so a record reaches the handler only while the sink still takes it; one that
            // comes after is sought back, never committed (a record no handler saw stays for the group's next reader)
            KafkaReceiver r = receiver;
            if (r != null) {
                r.subscriptions().forEach(KafkaReceiver.Subscription::close);
            }
            this.sink = null;
        };
    }

    // ---- queries ----

    @Override
    public QueryResult query(String asset, Map<String, String> parameters) {
        if (!config.asset().equals(asset)) {
            return QueryResult.failed("unknown asset " + asset);
        }
        Map<String, String> p = parameters == null ? Map.of() : parameters;
        for (String key : p.keySet()) {
            if (!Set.of("view", "q", "topic", "limit").contains(key)) {
                return QueryResult.failed("unknown parameter " + key + ": the views take view, topic and limit");
            }
        }
        // a client that names a query by q (a generic asset page) names the view
        String view = p.getOrDefault("view", p.getOrDefault("q", "status"));
        return switch (view) {
            case "status" -> QueryResult.of(statusRows());
            case "recent" -> recentRows(p.get("topic"), p.get("limit"));
            default -> QueryResult.failed("the views are status and recent, not " + view);
        };
    }

    private QueryResult recentRows(String topic, String limitText) {
        int limit = config.recentLimit();
        if (limitText != null && !limitText.isBlank()) {
            try {
                limit = Integer.parseInt(limitText.strip());
            } catch (NumberFormatException e) {
                return QueryResult.failed("limit is a whole number");
            }
            if (limit < 1 || limit > config.recentLimit()) {
                return QueryResult.failed("limit is 1 to " + config.recentLimit());
            }
        }
        if (topic != null && !topic.isBlank() && config.topic(topic, KafkaConfig.Op.RECEIVE).isEmpty()) {
            return QueryResult.failed("topic " + topic + " is not a receive topic of this card");
        }
        Instant oldest = clock.instant().minus(config.freshness());
        List<Recent> all = new ArrayList<>();
        recent.forEach((t, ring) -> {
            if (topic == null || topic.isBlank() || topic.equals(t)) {
                synchronized (ring) {
                    ring.removeIf(r -> r.at().isBefore(oldest));
                    all.addAll(ring);
                }
            }
        });
        all.sort(Comparator.comparing(Recent::at).reversed());
        return QueryResult.of(all.stream().limit(limit).map(Recent::row).toList());
    }

    // ---- operations ----

    @Override
    public InvokeResult invoke(String asset, String operation, Map<String, String> params, String invocationId) {
        if (!config.asset().equals(asset)) {
            return InvokeResult.failed("unknown-operation", "asset", "this provider serves " + config.asset());
        }
        Map<String, String> p = params == null ? Map.of() : params;
        if (!operation.equals("status") && !refused.isEmpty()) {
            return InvokeResult.failed("target-error", "guard", refused);
        }
        if (!operation.equals("status") && receiver == null) {
            ClusterWatch w = watch;
            String why = w == null || w.lastError().isEmpty() ? "no probe round has passed yet" : w.lastError();
            return InvokeResult.failed("target-error", "broker", "the cluster has not been checked yet: " + why);
        }
        try {
            return switch (operation) {
                case "send" -> send(p, invocationId);
                case "request" -> request(p, invocationId);
                case "reply" -> reply(p, invocationId);
                case "receive" -> receiveOp(p);
                case "pause" -> pauseOrResume(p, true);
                case "resume" -> pauseOrResume(p, false);
                case "status" -> InvokeResult.of(status());
                default -> InvokeResult.failed("unknown-operation", "card", "the operations are "
                        + String.join(", ", OPERATIONS));
            };
        } catch (BadParams b) {
            return InvokeResult.failed("bad-params", b.rule, b.getMessage());
        }
    }

    private static final class BadParams extends Exception {
        final String rule;

        BadParams(String rule, String message) {
            super(message);
            this.rule = rule;
        }
    }

    private InvokeResult send(Map<String, String> p, String invocationId) throws BadParams {
        Optional<InvokeResult> topicRefusal = refuseTopic(p.get("topic"), KafkaConfig.Op.SEND);
        if (topicRefusal.isPresent()) {
            return topicRefusal.get();
        }
        KafkaConfig.Topic t = config.topics().get(p.get("topic"));
        ProducerRecord<String, byte[]> record = record(t.name(), null, t, p, invocationId, SEND_PARAMS);
        return deliver(t, record, "send");
    }

    private InvokeResult reply(Map<String, String> p, String invocationId) throws BadParams {
        Optional<InvokeResult> topicRefusal = refuseTopic(p.get("topic"), KafkaConfig.Op.REPLY);
        if (topicRefusal.isPresent()) {
            return topicRefusal.get();
        }
        KafkaConfig.Topic t = config.topics().get(p.get("topic"));
        String correlation = p.get("correlation");
        if (correlation == null || correlation.isBlank()) {
            throw new BadParams("correlation", "reply needs the request's correlation (its row's correlation)");
        }
        byte[] id;
        try {
            id = Base64.getDecoder().decode(correlation.strip());
        } catch (IllegalArgumentException e) {
            throw new BadParams("correlation", "correlation is base64, as the request's row carries it");
        }
        if (id.length == 0 || id.length > 256) {
            throw new BadParams("correlation", "correlation is 1 to 256 bytes");
        }
        Integer partition = null;
        String part = p.get("partition");
        if (part != null && !part.isBlank()) {
            try {
                partition = Integer.parseInt(part.strip());
            } catch (NumberFormatException e) {
                throw new BadParams("partition", "partition is a whole number");
            }
            if (partition < 0) {
                throw new BadParams("partition", "partition is 0 or more");
            }
        }
        ProducerRecord<String, byte[]> record = record(t.name(), partition, t, p, invocationId, REPLY_PARAMS);
        record.headers().add(KafkaRecordRow.CORRELATION_ID, id);
        return deliver(t, record, "reply");
    }

    private InvokeResult deliver(KafkaConfig.Topic t, ProducerRecord<String, byte[]> record, String op) {
        Optional<InvokeResult> down = unreachable();
        if (down.isPresent()) {
            return down.get();
        }
        try {
            RecordMetadata md = guard.building(() -> template.send(record))
                    .get(config.sendWait().toMillis(), TimeUnit.MILLISECONDS).getRecordMetadata();
            counters.get(t.name()).sent.incrementAndGet();
            Map<String, String> out = new LinkedHashMap<>();
            out.put("topic", md.topic());
            out.put("partition", Integer.toString(md.partition()));
            out.put("offset", Long.toString(md.offset()));
            out.put("timestamp", md.hasTimestamp() ? Instant.ofEpochMilli(md.timestamp()).toString() : "");
            return InvokeResult.of(out);
        } catch (TimeoutException e) {
            counters.get(t.name()).lastError = op + " waited " + config.sendWait() + " for the broker";
            return InvokeResult.failed("timeout", "send", "the broker did not take the record within "
                    + config.sendWait() + "; it may still arrive, and the aspace-invocation-id header marks a duplicate");
        } catch (ExecutionException | RuntimeException e) {
            String why = ClusterWatch.rootMessage(e);
            counters.get(t.name()).lastError = op + ": " + why;
            return InvokeResult.failed("target-error", "broker", why);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return InvokeResult.failed("target-error", "broker", "interrupted");
        }
    }

    private InvokeResult request(Map<String, String> p, String invocationId) throws BadParams {
        Optional<InvokeResult> topicRefusal = refuseTopic(p.get("topic"), KafkaConfig.Op.REQUEST);
        if (topicRefusal.isPresent()) {
            return topicRefusal.get();
        }
        KafkaConfig.Topic t = config.topics().get(p.get("topic"));
        Duration timeout = config.maxReplyWait();
        String asked = p.get("timeout");
        if (asked != null && !asked.isBlank()) {
            try {
                timeout = Duration.parse(asked.strip());
            } catch (DateTimeParseException e) {
                throw new BadParams("timeout", "timeout is an ISO-8601 duration, such as PT5S");
            }
            if (!timeout.isPositive()) {
                throw new BadParams("timeout", "timeout is above zero");
            }
            if (timeout.compareTo(config.maxReplyWait()) > 0) {
                timeout = config.maxReplyWait();
            }
        }
        ProducerRecord<String, byte[]> record = record(t.name(), null, t, without(p, "timeout"), invocationId, SEND_PARAMS);
        Optional<InvokeResult> down = unreachable();
        if (down.isPresent()) {
            return down.get();
        }
        TopicCounters c = counters.get(t.name());
        try {
            Duration wait = timeout;
            ConsumerRecord<String, byte[]> answer = guard.building(() -> {
                try {
                    return requester.request(record, wait);
                } catch (Exception e) {
                    throw new Wrapped(e);
                }
            });
            c.sent.incrementAndGet();
            Map<String, String> out = new LinkedHashMap<>();
            KafkaFormat format = format(t, p);
            String value;
            try {
                value = format.decode(answer.value());
            } catch (KafkaFormat.Malformed m) {
                value = KafkaFormat.BYTES.decode(answer.value());
                out.put("valueFormat", "bytes");
            }
            out.put("value", value);
            out.put("key", answer.key() == null ? "" : answer.key());
            out.put("headers", KafkaRecordRow.headers(answer.headers()));
            out.put("topic", answer.topic());
            out.put("partition", Integer.toString(answer.partition()));
            out.put("offset", Long.toString(answer.offset()));
            var corr = answer.headers().lastHeader(KafkaRecordRow.CORRELATION_ID);
            out.put("correlation", corr == null ? "" : Base64.getEncoder().encodeToString(corr.value()));
            return InvokeResult.of(out);
        } catch (Wrapped w) {
            Throwable e = w.getCause();
            if (e instanceof KafkaRequester.ReplyTimeout) {
                c.sent.incrementAndGet();
                c.lastError = "request: no reply within " + timeout;
                return InvokeResult.failed("timeout", "reply", "no reply on " + config.replyTopic() + " within "
                        + timeout);
            }
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            String why = ClusterWatch.rootMessage(e);
            c.lastError = "request: " + why;
            return InvokeResult.failed("target-error", "broker", why);
        } catch (KafkaFormat.Malformed impossible) {
            return InvokeResult.failed("target-error", "reply", "the reply could not be read");
        }
    }

    private static final class Wrapped extends RuntimeException {
        Wrapped(Throwable cause) {
            super(cause);
        }
    }

    private InvokeResult receiveOp(Map<String, String> p) {
        Optional<InvokeResult> topicRefusal = refuseTopic(p.get("topic"), KafkaConfig.Op.RECEIVE);
        if (topicRefusal.isPresent()) {
            return topicRefusal.get();
        }
        if (sink == null) {
            return InvokeResult.failed("target-error", "runtime", "the card is not serving yet");
        }
        KafkaReceiver.Subscription s = receive(p.get("topic"));
        Map<String, String> out = new LinkedHashMap<>();
        out.put("state", s.state().wire());
        out.put("topic", s.topic());
        out.put("asset", config.asset());
        out.put("space", space);
        out.put("groupId", config.groupId());
        return InvokeResult.of(out);
    }

    /** Starts or confirms the listener of a receive topic. */
    private KafkaReceiver.Subscription receive(String topic) {
        KafkaConfig.Topic t = config.topics().get(topic);
        return receiver.subscribe(topic, record -> {
            Map<String, String> row = KafkaRecordRow.of(record, t.format());   // Malformed: skipped and counted
            Consumer<Change> to = sink;
            if (to == null) {
                // the card is closing: nothing took the record, so it is not committed (Hold seeks it back)
                throw new KafkaReceiver.Hold("the card is closing");
            }
            to.accept(new Change(config.asset(), record.topic() + "/" + record.partition() + "/" + record.offset(),
                    row, null, null, "upsert"));
            Instant now = clock.instant();
            Instant oldest = now.minus(config.freshness());
            Deque<Recent> ring = recent.computeIfAbsent(topic, k -> new ArrayDeque<>());
            synchronized (ring) {
                ring.addLast(new Recent(now, recentRow(row)));
                while (ring.size() > config.recentLimit() || ring.size() > 1 && ring.peekFirst().at().isBefore(oldest)) {
                    ring.removeFirst();
                }
            }
        });
    }

    /** The most characters of a received value the {@code recent} view keeps. */
    public static final int RECENT_VALUE_CHARS = 4096;
    /** The most characters of a received key, or of its headers, the {@code recent} view keeps. */
    public static final int RECENT_KEY_CHARS = 1024;

    /**
     * The row the {@code recent} ring keeps: the value cut to {@link #RECENT_VALUE_CHARS}, the key and the headers each to
     * {@link #RECENT_KEY_CHARS}, and {@code truncated} naming the fields that were cut. So a ring holds at most
     * {@code recentLimit} rows of about 6 K characters each (about 6 MB per topic at the 1,000 ceiling, 600 KB at the
     * default 100), whatever {@code maxValueBytes} admits. The space's entry keeps the whole row.
     */
    static Map<String, String> recentRow(Map<String, String> row) {
        Map<String, String> kept = new LinkedHashMap<>(row);
        List<String> cut = new ArrayList<>();
        cut(kept, "value", RECENT_VALUE_CHARS, cut);
        cut(kept, "key", RECENT_KEY_CHARS, cut);
        cut(kept, "headers", RECENT_KEY_CHARS, cut);
        if (!cut.isEmpty()) {
            kept.put("truncated", String.join(",", cut));
        }
        return kept;
    }

    private static void cut(Map<String, String> row, String field, int max, List<String> cut) {
        String v = row.get(field);
        if (v != null && v.length() > max) {
            row.put(field, v.substring(0, Character.isHighSurrogate(v.charAt(max - 1)) ? max - 1 : max));
            cut.add(field);
        }
    }

    private InvokeResult pauseOrResume(Map<String, String> p, boolean pause) {
        String topic = p.get("topic");
        List<String> topics;
        if (topic == null || topic.isBlank()) {
            topics = config.topicsFor(KafkaConfig.Op.RECEIVE);
        } else {
            Optional<InvokeResult> topicRefusal = refuseTopic(topic, KafkaConfig.Op.RECEIVE);
            if (topicRefusal.isPresent()) {
                return topicRefusal.get();
            }
            topics = List.of(topic);
        }
        Map<String, String> out = new LinkedHashMap<>();
        for (String name : topics) {
            Optional<KafkaReceiver.Subscription> s = receiver.subscription(name);
            s.ifPresent(sub -> {
                if (pause) {
                    sub.pause();
                } else {
                    sub.resume();
                }
            });
            out.put(name, s.map(sub -> sub.state().wire()).orElse("stopped"));
        }
        return InvokeResult.of(out);
    }

    // ---- status ----

    /** The cluster's state: {@code running}, {@code unreachable}, {@code refused} or {@code starting}. */
    public String clusterState() {
        if (!refused.isEmpty()) {
            return "refused";
        }
        ClusterWatch w = watch;
        return w == null ? "starting" : w.state().wire();
    }

    /** The {@code status} operation's answer: the cluster, its last error, and the topics' rows as JSON. */
    public Map<String, String> status() {
        Map<String, String> out = new LinkedHashMap<>();
        out.put("cluster", clusterState());
        out.put("lastError", lastClusterError());
        ArrayNode topics = KafkaFormat.MAPPER.createArrayNode();
        for (Map<String, String> row : statusRows()) {
            ObjectNode o = topics.addObject();
            row.forEach(o::put);
        }
        try {
            out.put("topics", KafkaFormat.MAPPER.writeValueAsString(topics));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
        return out;
    }

    private String lastClusterError() {
        if (!refused.isEmpty()) {
            return refused;
        }
        ClusterWatch w = watch;
        return w == null ? "" : w.lastError();
    }

    /** One row per topic: its ops, state, lag and counters. */
    public List<Map<String, String>> statusRows() {
        String cluster = clusterState();
        ClusterWatch w = watch;
        Map<String, Long> lags = w == null ? Map.of() : w.lags();
        KafkaRequester r = requester;
        List<Map<String, String>> rows = new ArrayList<>();
        for (KafkaConfig.Topic t : config.topics().values()) {
            TopicCounters c = counters.get(t.name());
            Optional<KafkaReceiver.Subscription> sub = receiver == null ? Optional.empty()
                    : receiver.subscription(t.name());
            KafkaReceiver.Counters rc = sub.map(KafkaReceiver.Subscription::counters)
                    .orElse(new KafkaReceiver.Counters(0, 0, 0, 0, 0, 0, 0));
            String state;
            if (cluster.equals("refused") || cluster.equals("unreachable")) {
                state = cluster;
            } else if (t.allows(KafkaConfig.Op.RECEIVE)) {
                state = sub.map(s -> s.state().wire()).orElse("stopped");
            } else {
                state = cluster.equals("starting") ? "starting" : "running";
            }
            Map<String, String> row = new LinkedHashMap<>();
            row.put("topic", t.name());
            row.put("ops", String.join(",", t.ops().stream().map(KafkaConfig.Op::wire).toList()));
            row.put("format", t.format().wire());
            row.put("state", state);
            row.put("cluster", cluster);
            Long lag = lags.get(t.name());
            row.put("lag", lag == null ? "" : Long.toString(lag));
            row.put("sent", Long.toString(c.sent.get()));
            row.put("received", Long.toString(rc.received()));
            row.put("skipped-oversize", Long.toString(rc.skippedOversize()));
            row.put("skipped-malformed", Long.toString(rc.skippedMalformed()));
            row.put("retried", Long.toString(rc.retried()));
            row.put("failed", Long.toString(rc.failed()));
            row.put("throttled", Long.toString(rc.throttled()));
            row.put("idle", Long.toString(rc.idle()));
            row.put("replies-late", r != null ? Long.toString(r.late(t.name())) : "0");
            row.put("lastError", c.lastError);
            rows.add(row);
        }
        return rows;
    }

    /** Runs a reachability round now (tests). */
    void probe() {
        ClusterWatch w = watch;
        if (w != null) {
            w.probe();
        }
    }

    // ---- helpers ----

    private Optional<InvokeResult> refuseTopic(String topic, KafkaConfig.Op op) {
        if (topic == null || topic.isBlank()) {
            return Optional.of(InvokeResult.failed("bad-params", "topic", op.wire() + " needs a topic: one of "
                    + String.join(", ", config.topicsFor(op))));
        }
        if (config.topic(topic, op).isEmpty()) {
            return Optional.of(InvokeResult.failed("refused-scope", "topic", "topic " + topic + " is not on this card's "
                    + op.wire() + " allowlist"));
        }
        if (receiver == null) {
            return Optional.of(InvokeResult.failed("target-error", "runtime", "the card's clients are not running"));
        }
        return Optional.empty();
    }

    private Optional<InvokeResult> unreachable() {
        if ("unreachable".equals(clusterState())) {
            return Optional.of(InvokeResult.failed("target-error", "broker", "the cluster is unreachable: "
                    + lastClusterError() + "; retry later"));
        }
        return Optional.empty();
    }

    private KafkaFormat format(KafkaConfig.Topic t, Map<String, String> p) throws BadParams {
        String f = p.get("format");
        if (f == null || f.isBlank()) {
            return t.format();
        }
        try {
            return KafkaFormat.of(f.strip());
        } catch (IllegalArgumentException e) {
            throw new BadParams("format", e.getMessage());
        }
    }

    private ProducerRecord<String, byte[]> record(String topic, Integer partition, KafkaConfig.Topic t,
                                                  Map<String, String> p, String invocationId, Set<String> known)
            throws BadParams {
        for (String key : p.keySet()) {
            if (!known.contains(key)) {
                throw new BadParams(key, "unknown parameter " + key);
            }
        }
        KafkaFormat format = format(t, p);
        byte[] value;
        try {
            value = format.encode(p.get("value"));
        } catch (KafkaFormat.Malformed m) {
            throw new BadParams("value", m.getMessage() + " (format " + format.wire() + ")");
        }
        if (value.length > t.maxValueBytes()) {
            throw new BadParams("size", "the value is " + value.length + " bytes; topic " + topic + " takes at most "
                    + t.maxValueBytes());
        }
        Headers headers;
        try {
            headers = KafkaRecordRow.parseHeaders(p.get("headers"));
        } catch (IllegalArgumentException e) {
            throw new BadParams("headers", e.getMessage());
        }
        if (invocationId != null && !invocationId.isEmpty()) {
            headers.add(KafkaRecordRow.INVOCATION_ID, invocationId.getBytes(StandardCharsets.UTF_8));
        }
        String key = p.get("key");
        int extra = key == null ? 0 : key.getBytes(StandardCharsets.UTF_8).length;
        for (var h : headers) {
            extra += h.key().getBytes(StandardCharsets.UTF_8).length + (h.value() == null ? 0 : h.value().length);
        }
        if (extra > KafkaClients.MAX_KEY_AND_HEADERS) {
            throw new BadParams("size", "the key and headers are " + extra + " bytes; at most "
                    + KafkaClients.MAX_KEY_AND_HEADERS);
        }
        return new ProducerRecord<>(topic, partition, null, key == null || key.isEmpty() ? null : key, value, headers);
    }

    private static Map<String, String> without(Map<String, String> p, String key) {
        Map<String, String> copy = new LinkedHashMap<>(p);
        copy.remove(key);
        return copy;
    }

    private synchronized void closeClients() {
        KafkaReceiver rc = receiver;
        if (rc != null) {
            rc.close();
        }
        KafkaRequester rq = requester;
        if (rq != null) {
            rq.close();
        }
        DefaultKafkaProducerFactory<String, byte[]> pf = producers;
        if (pf != null) {
            pf.destroy();
        }
    }

    /** Stops every client and the probe. */
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        ClusterWatch w = watch;
        if (w != null) {
            w.close();
        }
        closeClients();
    }

    /** The topics the receiver listens to now. */
    Collection<String> receiving() {
        KafkaReceiver r = receiver;
        return r == null ? List.of() : r.subscriptions().stream().map(KafkaReceiver.Subscription::topic).toList();
    }
}
