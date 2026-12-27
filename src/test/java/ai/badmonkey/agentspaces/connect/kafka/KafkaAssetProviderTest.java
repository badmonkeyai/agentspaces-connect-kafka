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

import ai.badmonkey.agentspaces.connect.AssetProvider.InvokeResult;
import ai.badmonkey.agentspaces.connect.MaterializingAssetProvider.Change;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;
import org.springframework.kafka.requestreply.RequestReplyFuture;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.InstantSource;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.RECEIVE;
import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.REPLY;
import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.REQUEST;
import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.SEND;
import static org.assertj.core.api.Assertions.assertThat;

/** The card's operations on one embedded KRaft broker (KC-01, KC-02, KC-05, KC-06, KC-07, KC-11, the reply op). */
@Timeout(120)
class KafkaAssetProviderTest {

    private static EmbeddedKafkaKraftBroker broker;
    private static String bootstrap;
    private static KafkaAssetProvider provider;
    private static final List<Change> changes = new CopyOnWriteArrayList<>();
    private static AutoCloseable feed;
    private static Kafkas.Responder echo;
    private static Kafkas.Responder slow;
    private static final CountDownLatch slowGate = new CountDownLatch(1);
    private static KafkaProducer<String, byte[]> raw;

    @BeforeAll
    static void start() {
        broker = Kafkas.broker("orders.in", "text.in", "bytes.in", "echo.requests", "slow.requests", "replies",
                "inbound.requests", "inbound.replies", "small.in", "feed.in", "closed.topic", "big.out", "wide.in");
        bootstrap = broker.getBrokersAsString();
        KafkaConfig config = Kafkas.config(bootstrap, "orders")
                .replyTopic("replies")
                .topic(KafkaConfig.Topic.of("orders.in", KafkaFormat.JSON, SEND, RECEIVE)
                        .offsetReset(KafkaConfig.OffsetReset.EARLIEST))
                .topic(KafkaConfig.Topic.of("text.in", KafkaFormat.STRING, SEND, RECEIVE)
                        .offsetReset(KafkaConfig.OffsetReset.EARLIEST))
                .topic(KafkaConfig.Topic.of("bytes.in", KafkaFormat.BYTES, SEND, RECEIVE)
                        .offsetReset(KafkaConfig.OffsetReset.EARLIEST))
                .topic(KafkaConfig.Topic.of("echo.requests", KafkaFormat.JSON, REQUEST))
                .topic(KafkaConfig.Topic.of("slow.requests", KafkaFormat.JSON, REQUEST))
                .topic(KafkaConfig.Topic.of("inbound.requests", KafkaFormat.JSON, RECEIVE)
                        .offsetReset(KafkaConfig.OffsetReset.EARLIEST))
                .topic(KafkaConfig.Topic.of("inbound.replies", KafkaFormat.JSON, REPLY))
                .topic(KafkaConfig.Topic.of("small.in", KafkaFormat.JSON, RECEIVE).maxValueBytes(64)
                        .offsetReset(KafkaConfig.OffsetReset.EARLIEST))
                .topic(KafkaConfig.Topic.of("feed.in", KafkaFormat.STRING, RECEIVE)
                        .offsetReset(KafkaConfig.OffsetReset.EARLIEST))
                .topic(KafkaConfig.Topic.of("big.out", KafkaFormat.BYTES, SEND).maxValueBytes(4 * 1024 * 1024))
                .topic(KafkaConfig.Topic.of("wide.in", KafkaFormat.STRING, RECEIVE).maxValueBytes(1024 * 1024)
                        .offsetReset(KafkaConfig.OffsetReset.EARLIEST))
                .build();
        provider = new KafkaAssetProvider(config, BrokerGuard.loopbackOnly(), "aspace-test-orders-reply-a", "data",
                InstantSource.system());
        provider.start();
        feed = provider.materialize(changes::add);
        echo = new Kafkas.Responder(bootstrap, "echo.requests", "", null);
        slow = new Kafkas.Responder(bootstrap, "slow.requests", "", slowGate);
        raw = Kafkas.producer(bootstrap);
    }

    @AfterAll
    static void stop() throws Exception {
        slowGate.countDown();
        raw.close();
        echo.close();
        slow.close();
        feed.close();
        provider.close();
        broker.destroy();
    }

    private static InvokeResult invoke(String op, Map<String, String> params) {
        return provider.invoke("orders", op, params, "inv-" + op + "-" + System.nanoTime());
    }

    private static List<Change> changesOn(String topic) {
        return changes.stream().filter(c -> topic.equals(c.row().get("topic"))).toList();
    }

    @Test
    void sendWritesOneRecordWithItsHeadersAndTheInvocationId() throws Exception {
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap,
                "group.id", "kc01", "auto.offset.reset", "earliest",
                "key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
                "value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer"))) {
            InvokeResult sent = provider.invoke("orders", "send", Map.of("topic", "orders.in", "key", "o-1",
                    "value", "{ \"order\": 1 }", "headers", "{\"source\":\"kc01\"}"), "inv-kc01");
            assertThat(sent.ok()).as("%s", sent).isTrue();
            assertThat(sent.result()).containsEntry("topic", "orders.in").containsKeys("partition", "offset", "timestamp");
            long offset = Long.parseLong(sent.result().get("offset"));
            TopicPartition tp = new TopicPartition("orders.in", 0);
            consumer.assign(List.of(tp));
            consumer.seek(tp, offset);
            ConsumerRecord<String, byte[]> got = null;
            long deadline = System.nanoTime() + Kafkas.WAIT.toNanos();
            while (got == null && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(500))) {
                    if (r.offset() == offset) {
                        got = r;
                    }
                }
            }
            assertThat(got).isNotNull();
            assertThat(got.key()).isEqualTo("o-1");
            assertThat(new String(got.value(), StandardCharsets.UTF_8)).isEqualTo("{\"order\":1}");
            assertThat(new String(got.headers().lastHeader("source").value(), StandardCharsets.UTF_8)).isEqualTo("kc01");
            assertThat(new String(got.headers().lastHeader(KafkaRecordRow.INVOCATION_ID).value(), StandardCharsets.UTF_8))
                    .isEqualTo("inv-kc01");
        }
    }

    @Test
    void requestReturnsTheEchoAndASilentResponderTimesOutThenCountsTheLateReply() throws Exception {
        InvokeResult answered = invoke("request", Map.of("topic", "echo.requests", "key", "q-1",
                "value", "{\"ask\":\"ping\"}", "timeout", "PT20S"));
        assertThat(answered.ok()).as("%s", answered).isTrue();
        assertThat(answered.result()).containsEntry("value", "{\"ask\":\"ping\"}").containsEntry("key", "q-1");
        assertThat(answered.result().get("headers")).contains("\"responder\":\"echo.requests\"");
        assertThat(answered.result().get("correlation")).isNotBlank();

        InvokeResult silent = invoke("request", Map.of("topic", "slow.requests", "value", "{\"ask\":\"late\"}",
                "timeout", "PT1S"));
        assertThat(silent.ok()).isFalse();
        assertThat(silent.error()).isEqualTo("timeout");
        assertThat(silent.result()).containsEntry("rule", "reply");
        assertThat(slow.received.await(10, TimeUnit.SECONDS)).isTrue();
        slowGate.countDown();   // the responder answers now, after the request timed out
        Kafkas.await("kafka.request.late", () -> row("slow.requests").get("replies-late").equals("1"),
                () -> row("slow.requests").toString());
        assertThat(row("echo.requests")).containsEntry("replies-late", "0");
    }

    @Test
    void receiveWritesOneChangePerRecordAndPauseHoldsUntilResume() throws Exception {
        InvokeResult started = invoke("receive", Map.of("topic", "feed.in"));
        assertThat(started.ok()).as("%s", started).isTrue();
        assertThat(started.result()).containsEntry("state", "running").containsEntry("space", "data")
                .containsEntry("groupId", "aspace-test-orders").containsEntry("asset", "orders");
        for (int i = 0; i < 5; i++) {
            Kafkas.produce(raw, "feed.in", "k" + i, "line " + i);
        }
        Kafkas.await("kafka.receive.first", () -> changesOn("feed.in").size() == 5, () -> changesOn("feed.in").toString());
        Change first = changesOn("feed.in").getFirst();
        assertThat(first.asset()).isEqualTo("orders");
        assertThat(first.op()).isEqualTo("upsert");
        assertThat(first.key()).isEqualTo("feed.in/0/0");
        assertThat(first.row()).containsEntry("value", "line 0").containsEntry("format", "string")
                .containsEntry("key", "k0").containsEntry("partition", "0");

        InvokeResult paused = invoke("pause", Map.of("topic", "feed.in"));
        assertThat(paused.result()).containsEntry("feed.in", "paused");
        for (int i = 5; i < 8; i++) {
            Kafkas.produce(raw, "feed.in", "k" + i, "line " + i);   // in the log once the broker answers
        }
        // F5: the consumer polls on while paused; each idle interval is a poll that found nothing. Two of them after the
        // records were in the log prove the pause held: a running consumer gets a record in the first poll after it.
        long idleAfterProduce = Long.parseLong(row("feed.in").get("idle"));
        Kafkas.await("kafka.pause.polled-while-paused",
                () -> Long.parseLong(row("feed.in").get("idle")) >= idleAfterProduce + 2, () -> row("feed.in").toString());
        assertThat(changesOn("feed.in")).as("no record is delivered while paused").hasSize(5);
        provider.probe();
        assertThat(row("feed.in")).containsEntry("state", "paused").containsEntry("lag", "3");

        InvokeResult resumed = invoke("resume", Map.of());
        assertThat(resumed.result()).containsEntry("feed.in", "running");
        Kafkas.await("kafka.receive.resumed", () -> changesOn("feed.in").size() == 8, () -> changesOn("feed.in").toString());
        assertThat(changesOn("feed.in").get(7).row()).containsEntry("value", "line 7");
        Kafkas.await("kafka.receive.lag", () -> {
            provider.probe();
            return "0".equals(row("feed.in").get("lag"));
        }, () -> row("feed.in").toString());
        var recent = provider.query("orders", Map.of("view", "recent", "topic", "feed.in", "limit", "2"));
        assertThat(recent.error()).isNull();
        assertThat(recent.rows()).extracting(r -> r.get("value")).containsExactly("line 7", "line 6");
    }

    /** Perf review item 6 (S6): a value over Kafka's default 1 MiB request size that the topic admits is sent. */
    @Test
    void aValueTheTopicAdmitsAboveOneMebibyteIsSent() {
        byte[] value = new byte[2 * 1024 * 1024];
        java.util.Arrays.fill(value, (byte) 7);
        InvokeResult sent = invoke("send", Map.of("topic", "big.out", "value", Base64.getEncoder().encodeToString(value)));
        assertThat(sent.ok()).as("%s", sent).isTrue();
        InvokeResult tooBig = invoke("send", Map.of("topic", "big.out", "value",
                Base64.getEncoder().encodeToString(new byte[4 * 1024 * 1024 + 1])));
        assertThat(tooBig.error()).isEqualTo("bad-params");
        assertThat(tooBig.result()).containsEntry("rule", "size");
        InvokeResult wideKey = invoke("send", Map.of("topic", "big.out", "value", "AA==", "key", "k".repeat(40_000)));
        assertThat(wideKey.error()).as("the key and headers fit the producer's headroom").isEqualTo("bad-params");
    }

    /** Perf review item 7 (S5): the recent ring keeps a few KiB of each value; the space's entry keeps it whole. */
    @Test
    void theRecentViewKeepsACutValueAndTheEntryTheWholeOne() throws Exception {
        assertThat(invoke("receive", Map.of("topic", "wide.in")).ok()).isTrue();
        String wide = "w".repeat(100_000);
        Kafkas.produce(raw, "wide.in", "wide", wide);
        Kafkas.produce(raw, "wide.in", "narrow", "short");
        Kafkas.await("kafka.recent.wide", () -> changesOn("wide.in").size() == 2, () -> row("wide.in").toString());
        assertThat(changesOn("wide.in").getFirst().row().get("value")).hasSize(100_000);
        var rows = provider.query("orders", Map.of("view", "recent", "topic", "wide.in")).rows();
        Map<String, String> cut = rows.stream().filter(r -> "wide".equals(r.get("key"))).findFirst().orElseThrow();
        assertThat(cut.get("value")).as("RECENT_VALUE_CHARS").hasSize(4096);
        assertThat(cut).containsEntry("truncated", "value");
        assertThat(rows.stream().filter(r -> "narrow".equals(r.get("key"))).findFirst().orElseThrow())
                .containsEntry("value", "short").doesNotContainKey("truncated");
    }

    @Test
    void jsonStringAndBytesRoundTripAndJsonIgnoresTypeHeaders() throws Exception {
        assertThat(invoke("receive", Map.of("topic", "orders.in")).ok()).isTrue();
        assertThat(invoke("receive", Map.of("topic", "text.in")).ok()).isTrue();
        assertThat(invoke("receive", Map.of("topic", "bytes.in")).ok()).isTrue();
        byte[] binary = {0, 1, 2, (byte) 0xff, (byte) 0xfe};
        String b64 = Base64.getEncoder().encodeToString(binary);
        assertThat(invoke("send", Map.of("topic", "orders.in", "key", "rt", "value", "{\"n\": [1, 2]}")).ok()).isTrue();
        assertThat(invoke("send", Map.of("topic", "text.in", "value", "héllo wörld")).ok()).isTrue();
        assertThat(invoke("send", Map.of("topic", "bytes.in", "value", b64)).ok()).isTrue();
        // a JSON record carrying Spring's type header: the connector reads a tree, and the header picks nothing
        ProducerRecord<String, byte[]> typed = new ProducerRecord<>("orders.in", "typed",
                "{\"evil\":true}".getBytes(StandardCharsets.UTF_8));
        typed.headers().add("__TypeId__", "java.lang.ProcessBuilder".getBytes(StandardCharsets.UTF_8));
        raw.send(typed).get(10, TimeUnit.SECONDS);
        Kafkas.await("kafka.formats.arrive", () -> changesOn("orders.in").stream().anyMatch(c -> "typed".equals(c.row().get("key")))
                        && changesOn("text.in").size() >= 1 && changesOn("bytes.in").size() >= 1,
                () -> changes.toString());
        assertThat(changesOn("orders.in")).anySatisfy(c -> assertThat(c.row()).containsEntry("key", "rt")
                .containsEntry("value", "{\"n\":[1,2]}"));
        assertThat(changesOn("orders.in")).anySatisfy(c -> assertThat(c.row()).containsEntry("key", "typed")
                .containsEntry("value", "{\"evil\":true}"));
        assertThat(changesOn("text.in").getFirst().row()).containsEntry("value", "héllo wörld");
        assertThat(changesOn("bytes.in").getFirst().row()).containsEntry("value", b64).containsEntry("format", "bytes");
        assertThat(invoke("send", Map.of("topic", "orders.in", "value", "{not json")).error()).isEqualTo("bad-params");
        assertThat(invoke("send", Map.of("topic", "bytes.in", "value", "***")).error()).isEqualTo("bad-params");
    }

    @Test
    void anOpOnATopicOffItsAllowlistIsRefused() {
        InvokeResult offList = invoke("send", Map.of("topic", "closed.topic", "value", "{}"));
        assertThat(offList.error()).isEqualTo("refused-scope");
        assertThat(offList.result()).containsEntry("rule", "topic");
        assertThat(invoke("send", Map.of("topic", "echo.requests", "value", "{}")).error())
                .as("a request topic is not a send topic").isEqualTo("refused-scope");
        assertThat(invoke("receive", Map.of("topic", "orders.out")).error()).isEqualTo("refused-scope");
        assertThat(invoke("reply", Map.of("topic", "orders.in", "correlation", "AAAA", "value", "{}")).error())
                .isEqualTo("refused-scope");
        assertThat(invoke("send", Map.of("value", "{}")).error()).isEqualTo("bad-params");
        assertThat(invoke("send", Map.of("topic", "orders.in", "value", "{}", "headers", "{\"kafka_correlationId\":\"x\"}"))
                .error()).as("the connector's own headers").isEqualTo("bad-params");
        assertThat(invoke("send", Map.of("topic", "orders.in", "value", "{}", "partition", "0")).error())
                .isEqualTo("bad-params");
    }

    @Test
    void replyAnswersARequestThatStartedInKafka() throws Exception {
        assertThat(invoke("receive", Map.of("topic", "inbound.requests")).ok()).isTrue();
        Map<String, Object> props = new HashMap<>(Map.of("bootstrap.servers", bootstrap,
                "key.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                "value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer"));
        DefaultKafkaProducerFactory<String, byte[]> pf = new DefaultKafkaProducerFactory<>(props);
        ContainerProperties cp = new ContainerProperties("inbound.replies");
        cp.setGroupId("external-requester");
        KafkaMessageListenerContainer<String, byte[]> replies = new KafkaMessageListenerContainer<>(
                new DefaultKafkaConsumerFactory<>(Map.of("bootstrap.servers", bootstrap,
                        "key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
                        "value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")), cp);
        ReplyingKafkaTemplate<String, byte[], byte[]> external = new ReplyingKafkaTemplate<>(pf, replies);
        external.start();
        try {
            assertThat(external.waitForAssignment(Duration.ofSeconds(20))).isTrue();
            RequestReplyFuture<String, byte[], byte[]> future = external.sendAndReceive(
                    new ProducerRecord<>("inbound.requests", "ext-1", "{\"q\":\"stock?\"}".getBytes(StandardCharsets.UTF_8)),
                    Duration.ofSeconds(30));
            Kafkas.await("kafka.reply.request-arrives", () -> !changesOn("inbound.requests").isEmpty(),
                    () -> changes.toString());
            Map<String, String> row = changesOn("inbound.requests").getFirst().row();
            assertThat(row).containsEntry("replyTopic", "inbound.replies").containsKey("correlation");
            InvokeResult replied = invoke("reply", Map.of("topic", row.get("replyTopic"),
                    "correlation", row.get("correlation"), "key", "ext-1", "value", "{\"stock\":7}"));
            assertThat(replied.ok()).as("%s", replied).isTrue();
            ConsumerRecord<String, byte[]> answer = future.get(30, TimeUnit.SECONDS);
            assertThat(new String(answer.value(), StandardCharsets.UTF_8)).isEqualTo("{\"stock\":7}");
            assertThat(invoke("reply", Map.of("topic", "inbound.replies", "value", "{}")).error()).isEqualTo("bad-params");
        } finally {
            external.stop();
            pf.destroy();
        }
    }

    @Test
    void oversizeAndMalformedRecordsAreSkippedAndCountedAndThePartitionKeepsMoving() throws Exception {
        assertThat(invoke("receive", Map.of("topic", "small.in")).ok()).isTrue();
        Kafkas.produce(raw, "small.in", "a", "{\"ok\":1}");
        Kafkas.produce(raw, "small.in", "b", "{\"pad\":\"" + "x".repeat(200) + "\"}");
        Kafkas.produce(raw, "small.in", "c", "{broken");
        Kafkas.produce(raw, "small.in", "d", new byte[]{(byte) 0xc3, (byte) 0x28});
        Kafkas.produce(raw, "small.in", "e", "{\"ok\":2}");
        Kafkas.await("kafka.skip.moves", () -> changesOn("small.in").size() == 2, () -> row("small.in").toString());
        assertThat(changesOn("small.in")).extracting(c -> c.row().get("key")).containsExactly("a", "e");
        assertThat(row("small.in")).containsEntry("skipped-oversize", "1").containsEntry("skipped-malformed", "2")
                .containsEntry("received", "2");
    }

    @Test
    void statusNamesTheClusterAndEveryTopic() {
        provider.probe();
        InvokeResult status = invoke("status", Map.of());
        assertThat(status.ok()).isTrue();
        assertThat(status.result()).containsEntry("cluster", "running");
        assertThat(status.result().get("topics")).contains("\"topic\":\"orders.in\"")
                .contains("\"topic\":\"inbound.replies\"").doesNotContain(bootstrap);
        assertThat(provider.query("orders", Map.of("q", "status")).rows()).as("a client names the view by q")
                .extracting(r -> r.get("topic")).contains("orders.in", "feed.in");
        assertThat(provider.query("orders", Map.of("view", "nope")).error()).contains("status and recent");
        assertThat(provider.query("orders", Map.of("x", "1")).error()).contains("unknown parameter");
    }

    private static Map<String, String> row(String topic) {
        return provider.statusRows().stream().filter(r -> topic.equals(r.get("topic"))).findFirst().orElseThrow();
    }
}
