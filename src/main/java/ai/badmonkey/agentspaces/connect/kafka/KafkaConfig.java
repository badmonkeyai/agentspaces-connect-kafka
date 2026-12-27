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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * One Kafka card's settings: the cluster, the security, the consumer group, the reply topic, and the topics each
 * operation may use (srad/agentspaces-connect-kafka.md §3.1, P3). Nothing here holds a secret: {@link KafkaSecurity}
 * reads its secrets from suppliers when a client is built.
 *
 * @param cluster             the cluster's name, in the card's uri {@code kafka://<cluster>/<asset>}
 * @param asset               the card's asset name
 * @param bootstrap           the bootstrap brokers, {@code host:port}
 * @param clientId            the Kafka client id; the producer's network thread carries it in its name
 * @param groupId             the consumer group, one per deployment
 * @param replyTopic          the topic replies to {@code request} arrive on; blank when no topic allows request
 * @param maxReplyWait        the longest a request waits for its reply (PT10S by default, PT30S at most)
 * @param sendWait            the longest an operation waits for the broker to take a record (PT10S by default, PT30S at
 *                            most)
 * @param freshness           the lease of each received entry and the card's freshness (PT10M by default, 60 s at least)
 * @param probeEvery          how often the cluster's reachability and advertised brokers are checked (PT10S by default)
 * @param reconnectBackoffMax the longest the clients back off between reconnects (PT60S by default)
 * @param recentLimit         how many received rows the {@code recent} view keeps per topic (100 by default, 1000 at
 *                            most)
 * @param topics              the topics, by name
 * @param security            SASL and TLS, or PLAINTEXT with {@link Builder#plainForDevelopment()}
 * @param plainForDevelopment whether PLAINTEXT is admitted
 */
public record KafkaConfig(String cluster, String asset, List<String> bootstrap, String clientId, String groupId,
                          String replyTopic, Duration maxReplyWait, Duration sendWait, Duration freshness,
                          Duration probeEvery, Duration reconnectBackoffMax, int recentLimit,
                          Map<String, Topic> topics, KafkaSecurity security, boolean plainForDevelopment) {

    /** What an operation may do on a topic. */
    public enum Op {
        SEND, REQUEST, RECEIVE, REPLY;

        public String wire() {
            return name().toLowerCase(Locale.ROOT);
        }

        public static Op of(String wire) {
            for (Op op : values()) {
                if (op.wire().equals(wire)) {
                    return op;
                }
            }
            throw new IllegalArgumentException("a topic op is send, request, receive or reply, not " + wire);
        }
    }

    /** Where a new consumer group starts on a topic. */
    public enum OffsetReset {
        LATEST, EARLIEST;

        public String wire() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * One topic and what the card may do on it.
     *
     * @param name            the topic
     * @param ops             the operations allowed on it
     * @param format          how its values are read and written
     * @param offsetReset     where receiving starts when the group has no committed offset ({@code latest} by default)
     * @param maxValueBytes   the largest value taken or sent (256 KiB by default); a larger received one is skipped
     * @param maxPerSecond    the receive rate cap (200 by default): past it the listener waits for the budget
     * @param autoStart       whether receiving starts when the card starts, with no {@code receive} call
     * @param deadLetterTopic where a record that keeps failing goes, blank for none
     */
    public record Topic(String name, Set<Op> ops, KafkaFormat format, OffsetReset offsetReset, int maxValueBytes,
                        int maxPerSecond, boolean autoStart, String deadLetterTopic) {

        public static final int DEFAULT_MAX_VALUE_BYTES = 256 * 1024;
        public static final int DEFAULT_MAX_PER_SECOND = 200;

        public Topic {
            require(name != null && name.matches(TOPIC) && !name.equals(".") && !name.equals(".."),
                    "a topic name is 1 to 249 of [A-Za-z0-9._-], not " + name);
            require(ops != null && !ops.isEmpty(), "topic " + name + " names no op (send, request, receive, reply)");
            ops = Collections.unmodifiableSet(EnumSet.copyOf(ops));
            format = format == null ? KafkaFormat.JSON : format;
            offsetReset = offsetReset == null ? OffsetReset.LATEST : offsetReset;
            maxValueBytes = maxValueBytes <= 0 ? DEFAULT_MAX_VALUE_BYTES : maxValueBytes;
            require(maxValueBytes <= 16 * 1024 * 1024, "topic " + name + " maxValueBytes is at most 16 MiB");
            maxPerSecond = maxPerSecond <= 0 ? DEFAULT_MAX_PER_SECOND : maxPerSecond;
            deadLetterTopic = deadLetterTopic == null ? "" : deadLetterTopic;
            require(deadLetterTopic.isEmpty() || deadLetterTopic.matches(TOPIC),
                    "topic " + name + " deadLetterTopic is not a topic name");
            require(!autoStart || ops.contains(Op.RECEIVE), "topic " + name + " autoStart needs the receive op");
        }

        /** A topic with the defaults. */
        public static Topic of(String name, KafkaFormat format, Op... ops) {
            return new Topic(name, Set.of(ops), format, OffsetReset.LATEST, 0, 0, false, "");
        }

        public Topic offsetReset(OffsetReset reset) {
            return new Topic(name, ops, format, reset, maxValueBytes, maxPerSecond, autoStart, deadLetterTopic);
        }

        public Topic maxValueBytes(int bytes) {
            return new Topic(name, ops, format, offsetReset, bytes, maxPerSecond, autoStart, deadLetterTopic);
        }

        public Topic maxPerSecond(int perSecond) {
            return new Topic(name, ops, format, offsetReset, maxValueBytes, perSecond, autoStart, deadLetterTopic);
        }

        public Topic autoStart(boolean start) {
            return new Topic(name, ops, format, offsetReset, maxValueBytes, maxPerSecond, start, deadLetterTopic);
        }

        public Topic deadLetterTopic(String topic) {
            return new Topic(name, ops, format, offsetReset, maxValueBytes, maxPerSecond, autoStart, topic);
        }

        public boolean allows(Op op) {
            return ops.contains(op);
        }
    }

    static final String TOPIC = "[A-Za-z0-9._-]{1,249}";
    private static final String NAME = "[a-z0-9][a-z0-9-]{0,62}";
    private static final String CLIENT = "[A-Za-z0-9][A-Za-z0-9._-]{0,127}";
    private static final String HOST_PORT = "[A-Za-z0-9.\\-\\[\\]:]{1,253}:[0-9]{1,5}";
    /**
     * The longest {@code maxReplyWait} and {@code sendWait}. A connector runs one operation at a time per replica, so
     * a request to a silent responder, or a send to a slow broker, holds every other operation of the replica behind it
     * for that long; the ceiling bounds the wait.
     */
    public static final Duration MAX_REPLY_WAIT_CEILING = Duration.ofSeconds(30);
    /** The default {@code maxReplyWait} and {@code sendWait}. */
    public static final Duration DEFAULT_WAIT = Duration.ofSeconds(10);
    /** The most rows the {@code recent} view keeps per topic. */
    public static final int RECENT_LIMIT_CEILING = 1000;

    public KafkaConfig {
        require(cluster != null && cluster.matches(NAME), "cluster is [a-z0-9-], 1 to 63 characters, not " + cluster);
        require(asset != null && asset.matches(NAME), "asset is [a-z0-9-], 1 to 63 characters, not " + asset);
        require(bootstrap != null && !bootstrap.isEmpty(), "bootstrap names at least one broker, host:port");
        bootstrap = List.copyOf(bootstrap);
        for (String b : bootstrap) {
            require(b.matches(HOST_PORT), "bootstrap entry " + b + " is not host:port");
            int port = Integer.parseInt(b.substring(b.lastIndexOf(':') + 1));
            require(port > 0 && port < 65536, "bootstrap entry " + b + " has no valid port");
        }
        require(clientId != null && clientId.matches(CLIENT), "clientId is [A-Za-z0-9._-], not " + clientId);
        require(groupId != null && groupId.matches(CLIENT), "groupId is [A-Za-z0-9._-], not " + groupId);
        replyTopic = replyTopic == null ? "" : replyTopic;
        require(replyTopic.isEmpty() || replyTopic.matches(TOPIC), "replyTopic is not a topic name: " + replyTopic);
        maxReplyWait = maxReplyWait == null ? DEFAULT_WAIT : maxReplyWait;
        require(maxReplyWait.isPositive() && maxReplyWait.compareTo(MAX_REPLY_WAIT_CEILING) <= 0,
                "maxReplyWait is above zero and at most PT30S: the replica's other operations wait behind a request");
        sendWait = sendWait == null ? DEFAULT_WAIT : sendWait;
        require(sendWait.isPositive() && sendWait.compareTo(MAX_REPLY_WAIT_CEILING) <= 0,
                "sendWait is above zero and at most PT30S: the replica's other operations wait behind a send");
        freshness = freshness == null ? Duration.ofMinutes(10) : freshness;
        require(freshness.compareTo(Duration.ofSeconds(60)) >= 0, "freshness is at least 60 seconds");
        probeEvery = probeEvery == null ? Duration.ofSeconds(10) : probeEvery;
        require(probeEvery.compareTo(Duration.ofMillis(200)) >= 0, "probeEvery is at least 200 ms");
        reconnectBackoffMax = reconnectBackoffMax == null ? Duration.ofSeconds(60) : reconnectBackoffMax;
        require(reconnectBackoffMax.compareTo(Duration.ofSeconds(1)) >= 0, "reconnectBackoffMax is at least 1 s");
        recentLimit = recentLimit <= 0 ? 100 : recentLimit;
        require(recentLimit <= RECENT_LIMIT_CEILING, "recentLimit is at most " + RECENT_LIMIT_CEILING);
        require(topics != null && !topics.isEmpty(), "name at least one topic");
        topics = Collections.unmodifiableMap(new LinkedHashMap<>(topics));
        topics.forEach((k, t) -> require(k.equals(t.name()), "topic key " + k + " differs from its name"));
        boolean requests = topics.values().stream().anyMatch(t -> t.allows(Op.REQUEST));
        require(!requests || !replyTopic.isEmpty(), "a topic allows request, so name the replyTopic");
        require(replyTopic.isEmpty() || !topics.containsKey(replyTopic)
                        || !topics.get(replyTopic).allows(Op.RECEIVE),
                "the replyTopic is the reply container's; it cannot also be a receive topic");
        Objects.requireNonNull(security, "security (KafkaSecurity.plaintext() only with plainForDevelopment)");
        require(security.protocol() != KafkaSecurity.Protocol.PLAINTEXT || plainForDevelopment,
                "PLAINTEXT is for development only: call plainForDevelopment()");
    }

    /** The topic, if the operation may use it. */
    public java.util.Optional<Topic> topic(String name, Op op) {
        Topic t = name == null ? null : topics.get(name);
        return t != null && t.allows(op) ? java.util.Optional.of(t) : java.util.Optional.empty();
    }

    /** The topics the operation may use, in their declared order. */
    public List<String> topicsFor(Op op) {
        List<String> names = new ArrayList<>();
        topics.values().stream().filter(t -> t.allows(op)).forEach(t -> names.add(t.name()));
        return names;
    }

    public static Builder builder(String cluster, String asset) {
        return new Builder(cluster, asset);
    }

    private static void require(boolean ok, String why) {
        if (!ok) {
            throw new IllegalArgumentException(why);
        }
    }

    /** Builds a config; every field but the cluster, the asset, the bootstrap, the group and one topic has a default. */
    public static final class Builder {
        private final String cluster;
        private final String asset;
        private final List<String> bootstrap = new ArrayList<>();
        private String clientId;
        private String groupId;
        private String replyTopic = "";
        private Duration maxReplyWait;
        private Duration sendWait;
        private Duration freshness;
        private Duration probeEvery;
        private Duration reconnectBackoffMax;
        private int recentLimit;
        private final Map<String, Topic> topics = new LinkedHashMap<>();
        private KafkaSecurity security;
        private boolean plain;

        private Builder(String cluster, String asset) {
            this.cluster = cluster;
            this.asset = asset;
        }

        public Builder bootstrap(String... hostPorts) {
            bootstrap.addAll(List.of(hostPorts));
            return this;
        }

        public Builder bootstrap(List<String> hostPorts) {
            bootstrap.addAll(hostPorts);
            return this;
        }

        public Builder clientId(String id) {
            this.clientId = id;
            return this;
        }

        public Builder groupId(String id) {
            this.groupId = id;
            return this;
        }

        public Builder replyTopic(String topic) {
            this.replyTopic = topic;
            return this;
        }

        public Builder maxReplyWait(Duration wait) {
            this.maxReplyWait = wait;
            return this;
        }

        public Builder sendWait(Duration wait) {
            this.sendWait = wait;
            return this;
        }

        public Builder freshness(Duration lease) {
            this.freshness = lease;
            return this;
        }

        public Builder probeEvery(Duration every) {
            this.probeEvery = every;
            return this;
        }

        public Builder reconnectBackoffMax(Duration max) {
            this.reconnectBackoffMax = max;
            return this;
        }

        public Builder recentLimit(int limit) {
            this.recentLimit = limit;
            return this;
        }

        public Builder topic(Topic topic) {
            topics.put(topic.name(), topic);
            return this;
        }

        public Builder security(KafkaSecurity security) {
            this.security = security;
            return this;
        }

        /** Admits PLAINTEXT and sets it: for a broker on this machine, never for a shared one. */
        public Builder plainForDevelopment() {
            this.plain = true;
            if (security == null) {
                security = KafkaSecurity.plaintext();
            }
            return this;
        }

        public KafkaConfig build() {
            String client = clientId == null ? "aspace-kafka-" + asset : clientId;
            String group = groupId == null ? "aspace-kafka-" + asset : groupId;
            return new KafkaConfig(cluster, asset, bootstrap, client, group, replyTopic, maxReplyWait, sendWait,
                    freshness, probeEvery, reconnectBackoffMax, recentLimit, topics, security, plain);
        }
    }
}
