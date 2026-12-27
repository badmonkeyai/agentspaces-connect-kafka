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

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * The clients' properties, all of them, built in code (srad/agentspaces-connect-kafka.md §3.1, the hardening of an
 * outbound Kafka sink). Nothing a configuration names reaches these maps except the bootstrap, the client
 * id, the group and the token endpoint, each checked by {@link KafkaConfig} and {@link KafkaSecurity}. The secrets are
 * read from their suppliers here, at each build, and are never kept.
 */
public final class KafkaClients {

    /** The JVM property the Kafka client reads for the OAuth URLs it may call (Kafka 4.x, CVE-2025-27817). */
    public static final String ALLOWED_OAUTH_URLS = "org.apache.kafka.sasl.oauthbearer.allowed.urls";
    /** The JVM property the Kafka client reads for the JAAS login modules it may load (Kafka 4.x, CVE-2025-27818). */
    public static final String ALLOWED_LOGIN_MODULES = "org.apache.kafka.allowed.login.modules";
    static final String SCRAM_MODULE = "org.apache.kafka.common.security.scram.ScramLoginModule";
    static final String OAUTH_MODULE = "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule";
    private static final String OAUTH_HANDLER =
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler";
    private static final Set<String> OAUTH_URLS = new LinkedHashSet<>();

    /** The producer's network thread, as kafka-clients 4.4 names it. */
    public static String producerThread(KafkaConfig config) {
        return "kafka-producer-network-thread | " + config.clientId();
    }

    /** The admin client's thread, as kafka-clients 4.4 names it. */
    public static String adminThread(KafkaConfig config) {
        return "kafka-admin-client-thread | " + adminClientId(config);
    }

    /** The classic consumer protocol's heartbeat thread for a group, as kafka-clients 4.4 names it. */
    public static String heartbeatThread(String groupId) {
        return "kafka-coordinator-heartbeat-thread | " + groupId;
    }

    /** The OAuth re-login thread, which posts to the token endpoint again. */
    public static final String RELOGIN_THREAD = "kafka-expiring-relogin-thread-";

    /** The prefix of every listener container thread this library starts. */
    public static final String CONTAINER_THREAD = "aspace-kafka-";

    private KafkaClients() {
    }

    static String adminClientId(KafkaConfig config) {
        return config.clientId() + "-admin";
    }

    /**
     * The room a record needs beside its value in one produce request: the key and headers an operation may add
     * ({@link #MAX_KEY_AND_HEADERS}) and the record batch's own framing.
     */
    static final int REQUEST_HEADROOM = 64 * 1024;
    /** The most bytes an operation's key and headers may take together. */
    public static final int MAX_KEY_AND_HEADERS = 32 * 1024;
    /** Kafka's default {@code max.request.size}; the producer never asks for less. */
    static final int DEFAULT_MAX_REQUEST = 1024 * 1024;

    /**
     * The producer's {@code max.request.size}: the largest {@code maxValueBytes} of a topic it writes to (send,
     * request or reply) plus {@link #REQUEST_HEADROOM}, and never below Kafka's default of 1 MiB, so a value the card's
     * check admits is never refused by the producer. The broker's {@code message.max.bytes} (or the topic's
     * {@code max.message.bytes}) must admit it too.
     */
    public static int maxRequestSize(KafkaConfig config) {
        int largest = 0;
        for (KafkaConfig.Topic t : config.topics().values()) {
            if (t.allows(KafkaConfig.Op.SEND) || t.allows(KafkaConfig.Op.REQUEST) || t.allows(KafkaConfig.Op.REPLY)) {
                largest = Math.max(largest, t.maxValueBytes());
            }
        }
        return Math.max(DEFAULT_MAX_REQUEST, largest + REQUEST_HEADROOM);
    }

    /**
     * Builds every client's properties once, as a dry run, so a body whose secrets do not fit (a trust value that is not
     * PEM, a client key without its chain, a SASL value with a quote) is refused before anything running is stopped.
     * Nothing is set process-wide.
     *
     * @throws IllegalArgumentException naming what does not fit
     */
    public static void check(KafkaConfig config) {
        security(config.security(), new LinkedHashMap<>(), false);
    }

    /** The producer: idempotent, {@code acks=all}, string keys and byte values, sized for the largest value. */
    public static Map<String, Object> producer(KafkaConfig config) {
        Map<String, Object> p = common(config);
        p.put("client.id", config.clientId());
        p.put("max.request.size", Integer.toString(maxRequestSize(config)));
        p.put("enable.idempotence", "true");
        p.put("acks", "all");
        p.put("delivery.timeout.ms", "120000");
        p.put("request.timeout.ms", "30000");
        p.put("linger.ms", "5");
        p.put("max.block.ms", "10000");
        p.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        return p;
    }

    /**
     * A consumer of one group: the classic group protocol (so no unnamed background thread dials), offsets committed
     * by the container after the records' work returns, at most 100 records a poll. Each consumer has its own client
     * id, {@code <clientId>-consumer<suffix>} (the receive topic's or the reply container's), so their metrics, quotas
     * and JMX names stay apart. The group rebalances cooperatively ({@code CooperativeStickyAssignor}): the card runs one
     * consumer per receive topic in one group, and starting or stopping one moves only its own partitions, where the
     * default eager assignor revoked every topic's partitions in the group at each change.
     *
     * @param suffix appended to the client id, such as {@code -orders.in} or {@code -reply}
     */
    public static Map<String, Object> consumer(KafkaConfig config, String groupId, KafkaConfig.OffsetReset reset,
                                               String suffix) {
        Map<String, Object> p = common(config);
        p.put("client.id", config.clientId() + "-consumer" + (suffix == null ? "" : suffix));
        p.put("group.id", groupId);
        p.put("group.protocol", "classic");
        p.put("partition.assignment.strategy", "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");
        p.put("enable.auto.commit", "false");
        p.put("auto.offset.reset", reset.wire());
        p.put("max.poll.records", "100");
        p.put("max.poll.interval.ms", "300000");
        p.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        return p;
    }

    /** The admin client the reachability probe uses. */
    public static Map<String, Object> admin(KafkaConfig config) {
        Map<String, Object> p = common(config);
        p.put("client.id", adminClientId(config));
        p.put("request.timeout.ms", "5000");
        p.put("default.api.timeout.ms", "10000");
        return p;
    }

    private static Map<String, Object> common(KafkaConfig config) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("bootstrap.servers", String.join(",", config.bootstrap()));
        p.put("client.dns.lookup", "use_all_dns_ips");
        p.put("reconnect.backoff.ms", "1000");
        p.put("reconnect.backoff.max.ms", Long.toString(config.reconnectBackoffMax().toMillis()));
        security(config.security(), p, true);
        return p;
    }

    /** @param apply whether to set the JVM properties a real client needs; a dry run ({@link #check}) sets none */
    private static void security(KafkaSecurity s, Map<String, Object> p, boolean apply) {
        p.put("security.protocol", s.protocol().name());
        if (s.protocol() == KafkaSecurity.Protocol.PLAINTEXT) {
            return;
        }
        if (apply) {
            allowLoginModules();
        }
        if (s.trustPem() != null) {
            String pem = read(s.trustPem());
            if (!pem.contains("-----BEGIN CERTIFICATE-----") || !pem.contains("-----END CERTIFICATE-----")) {
                throw new IllegalArgumentException("the trusted certificates are not PEM certificates");
            }
            p.put("ssl.truststore.type", "PEM");
            p.put("ssl.truststore.certificates", pem);
        }
        p.put("ssl.endpoint.identification.algorithm", "https");
        if (s.protocol() == KafkaSecurity.Protocol.SSL) {
            String pem = read(s.keyPem());
            int key = pem.indexOf("-----BEGIN ");
            String keyBlock = block(pem, "PRIVATE KEY");
            String chain = certificates(pem);
            if (key < 0 || keyBlock == null || chain.isEmpty()) {
                throw new IllegalArgumentException("the client key holds a PEM private key and its certificate chain");
            }
            p.put("ssl.keystore.type", "PEM");
            p.put("ssl.keystore.key", keyBlock);
            p.put("ssl.keystore.certificate.chain", chain);
            return;
        }
        String user = jaasValue(s.user(), "user");
        String secret = jaasValue(s.secret(), "secret");
        p.put("sasl.mechanism", s.mechanism().wire());
        if (s.mechanism() == KafkaSecurity.Mechanism.OAUTHBEARER) {
            p.put("sasl.jaas.config", OAUTH_MODULE + " required clientId=\"" + user + "\" clientSecret=\"" + secret + "\";");
            p.put("sasl.login.callback.handler.class", OAUTH_HANDLER);
            p.put("sasl.oauthbearer.token.endpoint.url", s.tokenEndpoint());
            if (apply) {
                allowOAuthUrl(s.tokenEndpoint());
            }
        } else {
            p.put("sasl.jaas.config", SCRAM_MODULE + " required username=\"" + user + "\" password=\"" + secret + "\";");
        }
    }

    /** The two login modules the connector uses, and no other (CVE-2025-27818). */
    static void allowLoginModules() {
        System.setProperty(ALLOWED_LOGIN_MODULES, SCRAM_MODULE + "," + OAUTH_MODULE);
    }

    private static synchronized void allowOAuthUrl(String url) {
        OAUTH_URLS.add(url);
        System.setProperty(ALLOWED_OAUTH_URLS, String.join(",", OAUTH_URLS));
    }

    private static String read(Supplier<char[]> supplier) {
        char[] chars = supplier.get();
        if (chars == null || chars.length == 0) {
            throw new IllegalArgumentException("a security secret is missing");
        }
        try {
            return new String(chars);
        } finally {
            Arrays.fill(chars, '\0');
        }
    }

    /** A value for the JAAS line; one that could break out of it is refused without naming it. */
    private static String jaasValue(Supplier<char[]> supplier, String what) {
        String value = read(supplier);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7f || c == '"' || c == ';' || c == '\\') {
                throw new IllegalArgumentException("the SASL " + what + " holds a quote, semicolon, backslash or "
                        + "control character");
            }
        }
        return value;
    }

    private static String block(String pem, String kind) {
        int start = pem.indexOf("-----BEGIN ");
        while (start >= 0) {
            int lineEnd = pem.indexOf("-----", start + 11);
            String label = lineEnd < 0 ? "" : pem.substring(start + 11, lineEnd);
            int end = pem.indexOf("-----END " + label + "-----", start);
            if (end < 0) {
                return null;
            }
            end += ("-----END " + label + "-----").length();
            if (label.endsWith(kind)) {
                return pem.substring(start, end);
            }
            start = pem.indexOf("-----BEGIN ", end);
        }
        return null;
    }

    private static String certificates(String pem) {
        StringBuilder chain = new StringBuilder();
        int at = 0;
        while (true) {
            int start = pem.indexOf("-----BEGIN CERTIFICATE-----", at);
            if (start < 0) {
                break;
            }
            int end = pem.indexOf("-----END CERTIFICATE-----", start);
            if (end < 0) {
                break;
            }
            end += "-----END CERTIFICATE-----".length();
            chain.append(pem, start, end).append('\n');
            at = end;
        }
        return chain.toString().strip();
    }
}
