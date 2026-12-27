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

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;

import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.RECEIVE;
import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.REQUEST;
import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.SEND;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The settings, the client properties and the formats, with no broker. */
class KafkaSettingsTest {

    private static final String CA = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----";

    private static KafkaConfig.Builder base() {
        return KafkaConfig.builder("orders", "orders-kafka").bootstrap("kafka.example.com:9093")
                .topic(KafkaConfig.Topic.of("orders.in", KafkaFormat.JSON, SEND, RECEIVE));
    }

    @Test
    void plaintextNeedsDevelopmentAndRequestNeedsAReplyTopic() {
        assertThatThrownBy(() -> base().security(KafkaSecurity.plaintext()).build())
                .hasMessageContaining("plainForDevelopment");
        assertThatThrownBy(() -> base().plainForDevelopment()
                .topic(KafkaConfig.Topic.of("q", KafkaFormat.JSON, REQUEST)).build())
                .hasMessageContaining("replyTopic");
        assertThatThrownBy(() -> base().plainForDevelopment().freshness(Duration.ofSeconds(10)).build())
                .hasMessageContaining("60 seconds");
        assertThatThrownBy(() -> base().plainForDevelopment().maxReplyWait(Duration.ofMinutes(3)).build())
                .hasMessageContaining("PT30S");
        assertThatThrownBy(() -> KafkaConfig.Topic.of("bad topic", KafkaFormat.JSON, SEND))
                .hasMessageContaining("topic name");
        assertThatThrownBy(() -> KafkaConfig.Topic.of("t", KafkaFormat.JSON, SEND).autoStart(true))
                .hasMessageContaining("receive");
        KafkaConfig ok = base().plainForDevelopment().build();
        assertThat(ok.groupId()).isEqualTo("aspace-kafka-orders-kafka");
        assertThat(ok.topic("orders.in", SEND)).isPresent();
        assertThat(ok.topic("orders.in", REQUEST)).isEmpty();
        assertThat(ok.topic("elsewhere", SEND)).isEmpty();
    }

    @Test
    void clientPropertiesAreBuiltInCodeAndReadSecretsOnlyFromSuppliers() {
        char[] password = "s3cret".toCharArray();
        KafkaConfig config = base().security(KafkaSecurity.scram(KafkaSecurity.Mechanism.SCRAM_SHA_512,
                "svc"::toCharArray, () -> password.clone(), CA::toCharArray)).build();
        assertThat(config.toString()).doesNotContain("s3cret").doesNotContain("svc");
        Map<String, Object> producer = KafkaClients.producer(config);
        assertThat(producer).containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-512").containsEntry("enable.idempotence", "true")
                .containsEntry("acks", "all").containsEntry("delivery.timeout.ms", "120000")
                .containsEntry("max.block.ms", "10000").containsEntry("ssl.truststore.type", "PEM")
                .containsEntry("reconnect.backoff.max.ms", "60000");
        assertThat((String) producer.get("sasl.jaas.config")).startsWith(KafkaClients.SCRAM_MODULE)
                .contains("username=\"svc\"").contains("password=\"s3cret\"");
        assertThat(System.getProperty(KafkaClients.ALLOWED_LOGIN_MODULES))
                .isEqualTo(KafkaClients.SCRAM_MODULE + "," + KafkaClients.OAUTH_MODULE);
        Map<String, Object> consumer = KafkaClients.consumer(config, "g-1", KafkaConfig.OffsetReset.LATEST, "-orders.in");
        assertThat(consumer).containsEntry("group.protocol", "classic").containsEntry("enable.auto.commit", "false")
                .containsEntry("max.poll.records", "100").containsEntry("auto.offset.reset", "latest");

        KafkaConfig quoted = base().security(KafkaSecurity.scram(KafkaSecurity.Mechanism.SCRAM_SHA_256,
                "svc"::toCharArray, "a\";b"::toCharArray, null)).build();
        assertThatThrownBy(() -> KafkaClients.producer(quoted)).hasMessageContaining("quote")
                .hasMessageNotContaining("a\";b");
        KafkaConfig empty = base().security(KafkaSecurity.scram(KafkaSecurity.Mechanism.SCRAM_SHA_256,
                "svc"::toCharArray, () -> new char[0], null)).build();
        assertThatThrownBy(() -> KafkaClients.producer(empty)).hasMessageContaining("missing");
    }

    /**
     * Perf review item 4 (S3): the runtime runs one operation at a time per replica, so a request to a silent responder
     * holds the others behind it. The waits are bounded: PT10S by default, PT30S at most (was PT30S and PT2M).
     */
    @Test
    void theRequestAndSendWaitsAreBoundedBecauseTheReplicasOtherOperationsWaitBehindThem() {
        KafkaConfig defaults = base().plainForDevelopment().build();
        assertThat(defaults.maxReplyWait()).isEqualTo(Duration.ofSeconds(10));
        assertThat(defaults.sendWait()).isEqualTo(Duration.ofSeconds(10));
        assertThat(KafkaConnector.invokeLease(defaults)).isEqualTo(Duration.ofSeconds(41));
        assertThat(base().plainForDevelopment().maxReplyWait(Duration.ofSeconds(30)).sendWait(Duration.ofSeconds(30))
                .build().maxReplyWait()).isEqualTo(Duration.ofSeconds(30));
        assertThatThrownBy(() -> base().plainForDevelopment().maxReplyWait(Duration.ofSeconds(31)).build())
                .hasMessageContaining("at most PT30S");
        assertThatThrownBy(() -> base().plainForDevelopment().sendWait(Duration.ofMinutes(1)).build())
                .hasMessageContaining("at most PT30S");
    }

    /** Perf review item 6: the producer is sized from the largest value a send, request or reply topic admits. */
    @Test
    void theProducerTakesTheLargestValueAWriteTopicAdmits() {
        KafkaConfig small = base().plainForDevelopment().build();
        assertThat(KafkaClients.producer(small)).containsEntry("max.request.size", Integer.toString(1024 * 1024));
        KafkaConfig large = base().plainForDevelopment()
                .topic(KafkaConfig.Topic.of("big.out", KafkaFormat.BYTES, SEND).maxValueBytes(16 * 1024 * 1024))
                .topic(KafkaConfig.Topic.of("bigger.in", KafkaFormat.BYTES, RECEIVE).maxValueBytes(16 * 1024 * 1024))
                .build();
        assertThat(KafkaClients.producer(large))
                .containsEntry("max.request.size", Integer.toString(16 * 1024 * 1024 + 64 * 1024));
        KafkaConfig receiveOnly = KafkaConfig.builder("c", "r").bootstrap("127.0.0.1:9092").plainForDevelopment()
                .topic(KafkaConfig.Topic.of("in", KafkaFormat.BYTES, RECEIVE).maxValueBytes(16 * 1024 * 1024)).build();
        assertThat(KafkaClients.maxRequestSize(receiveOnly)).as("a receive topic is never produced to")
                .isEqualTo(1024 * 1024);
    }

    /** Perf review item 5 (S4): each consumer its own client id, and cooperative rebalancing in the one group. */
    @Test
    void eachConsumerHasItsOwnClientIdAndTheGroupRebalancesCooperatively() {
        KafkaConfig config = base().plainForDevelopment().build();
        Map<String, Object> a = KafkaClients.consumer(config, "g", KafkaConfig.OffsetReset.LATEST, "-a.in");
        Map<String, Object> reply = KafkaClients.consumer(config, "g-reply", KafkaConfig.OffsetReset.LATEST, "-reply");
        assertThat(a.get("client.id")).isEqualTo("aspace-kafka-orders-kafka-consumer-a.in").isNotEqualTo(reply.get("client.id"));
        assertThat(a).containsEntry("partition.assignment.strategy",
                "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");
    }

    /** F4: the dry run refuses what a client build would, and sets nothing process-wide. */
    @Test
    void theDryRunRefusesSecretsThatDoNotFitAndSetsNothing() {
        String before = System.getProperty(KafkaClients.ALLOWED_OAUTH_URLS);
        KafkaConfig notPem = base().security(KafkaSecurity.oauth("https://dry-run.example.com/token", "c"::toCharArray,
                "s"::toCharArray, "not a certificate"::toCharArray)).build();
        assertThatThrownBy(() -> KafkaClients.check(notPem)).hasMessageContaining("not PEM");
        assertThat(System.getProperty(KafkaClients.ALLOWED_OAUTH_URLS)).isEqualTo(before);
        KafkaConfig quoted = base().security(KafkaSecurity.scram(KafkaSecurity.Mechanism.SCRAM_SHA_256,
                "svc"::toCharArray, "a\"b"::toCharArray, null)).build();
        assertThatThrownBy(() -> KafkaClients.check(quoted)).hasMessageContaining("quote");
        KafkaConfig noChain = base().security(KafkaSecurity.mtls(
                "-----BEGIN PRIVATE KEY-----\nAA\n-----END PRIVATE KEY-----"::toCharArray, null)).build();
        assertThatThrownBy(() -> KafkaClients.check(noChain)).hasMessageContaining("certificate chain");
        KafkaClients.check(base().security(KafkaSecurity.scram(KafkaSecurity.Mechanism.SCRAM_SHA_512,
                "svc"::toCharArray, "ok"::toCharArray, CA::toCharArray)).build());
    }

    @Test
    void oauthNeedsHttpsAndIsAllowedByUrl() {
        assertThatThrownBy(() -> KafkaSecurity.oauth("http://idp.example.com/token", "c"::toCharArray,
                "s"::toCharArray, null)).hasMessageContaining("https");
        KafkaConfig config = base().security(KafkaSecurity.oauth("https://idp.example.com/token", "c"::toCharArray,
                "s"::toCharArray, null)).build();
        Map<String, Object> admin = KafkaClients.admin(config);
        assertThat(admin).containsEntry("sasl.mechanism", "OAUTHBEARER")
                .containsEntry("sasl.oauthbearer.token.endpoint.url", "https://idp.example.com/token");
        assertThat(System.getProperty(KafkaClients.ALLOWED_OAUTH_URLS)).contains("https://idp.example.com/token");
    }

    @Test
    void formatsEncodeAndDecodeStrictly() throws Exception {
        assertThat(new String(KafkaFormat.JSON.encode("{ \"a\" : 1 }"), StandardCharsets.UTF_8)).isEqualTo("{\"a\":1}");
        assertThatThrownBy(() -> KafkaFormat.JSON.encode("{\"a\":1} trailing")).isInstanceOf(KafkaFormat.Malformed.class);
        assertThatThrownBy(() -> KafkaFormat.JSON.decode("{\"a\":1,\"a\":2}".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(KafkaFormat.Malformed.class);
        assertThatThrownBy(() -> KafkaFormat.STRING.decode(new byte[]{(byte) 0xc3, (byte) 0x28}))
                .isInstanceOf(KafkaFormat.Malformed.class);
        byte[] raw = {0, (byte) 0xff};
        assertThat(KafkaFormat.BYTES.encode(KafkaFormat.BYTES.decode(raw))).containsExactly(raw);
        assertThat(KafkaFormat.BYTES.decode(raw)).isEqualTo(Base64.getEncoder().encodeToString(raw));
        assertThat(KafkaFormat.JSON.decode(null)).isEmpty();
    }
}
