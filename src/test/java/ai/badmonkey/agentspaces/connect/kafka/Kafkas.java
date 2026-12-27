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

import ai.badmonkey.agentspaces.measure.Measure;
import ai.badmonkey.agentspaces.measure.Wait;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Test helpers: an embedded KRaft broker (no Docker), a raw producer, an echo responder, and measured waits. */
final class Kafkas {

    static final Duration WAIT = Duration.ofSeconds(30);

    private Kafkas() {
    }

    /** One KRaft broker on free ports, with one partition per topic; it takes records up to 8 MiB. */
    static EmbeddedKafkaKraftBroker broker(String... topics) {
        EmbeddedKafkaKraftBroker broker = new EmbeddedKafkaKraftBroker(1, 1, topics);
        broker.brokerProperty("message.max.bytes", Integer.toString(8 * 1024 * 1024));
        broker.afterPropertiesSet();
        return broker;
    }

    static KafkaConfig.Builder config(String bootstrap, String asset) {
        return KafkaConfig.builder("test", asset).bootstrap(bootstrap.split(",")).plainForDevelopment()
                .groupId("aspace-test-" + asset).probeEvery(Duration.ofMillis(300))
                .reconnectBackoffMax(Duration.ofSeconds(1)).maxReplyWait(Duration.ofSeconds(20));
    }

    static KafkaProducer<String, byte[]> producer(String bootstrap) {
        return new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap,
                "key.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                "value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer"));
    }

    static void produce(KafkaProducer<String, byte[]> producer, String topic, String key, byte[] value)
            throws Exception {
        producer.send(new ProducerRecord<>(topic, key, value)).get(10, TimeUnit.SECONDS);
    }

    static void produce(KafkaProducer<String, byte[]> producer, String topic, String key, String value)
            throws Exception {
        produce(producer, topic, key, value.getBytes(StandardCharsets.UTF_8));
    }

    /** The group's committed offset on partition 0 of a topic, -1 when it has none. */
    static long committed(String bootstrap, String group, String topic) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            OffsetAndMetadata o = offsets.get(new TopicPartition(topic, 0));
            return o == null ? -1 : o.offset();
        }
    }

    static void await(String metric, BooleanSupplier condition, java.util.function.Supplier<String> diagnostics) {
        Measure.await(metric, WAIT, condition, Wait.with().diagnostics(diagnostics));
    }

    /**
     * A responder on a request topic: copies the correlation header onto a reply to the request's reply topic. With a
     * gate, it holds each request until the gate opens (a late reply).
     */
    static final class Responder implements AutoCloseable {
        private final KafkaMessageListenerContainer<String, byte[]> container;
        private final DefaultKafkaProducerFactory<String, byte[]> producers;
        final CountDownLatch received = new CountDownLatch(1);

        Responder(String bootstrap, String topic, String prefix, CountDownLatch gate) {
            producers = new DefaultKafkaProducerFactory<>(Map.of("bootstrap.servers", bootstrap,
                    "key.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                    "value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer"));
            KafkaTemplate<String, byte[]> replies = new KafkaTemplate<>(producers);
            ContainerProperties props = new ContainerProperties(topic);
            props.setGroupId("responder-" + topic);
            props.setPollTimeout(500);
            props.setMessageListener((MessageListener<String, byte[]>) record -> {
                received.countDown();
                if (gate != null) {
                    try {
                        gate.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                Header replyTo = record.headers().lastHeader(KafkaRecordRow.REPLY_TOPIC);
                Header correlation = record.headers().lastHeader(KafkaRecordRow.CORRELATION_ID);
                RecordHeaders headers = new RecordHeaders();
                headers.add(KafkaRecordRow.CORRELATION_ID, correlation.value());
                headers.add("responder", topic.getBytes(StandardCharsets.UTF_8));
                String body = prefix + new String(record.value(), StandardCharsets.UTF_8);
                replies.send(new ProducerRecord<>(new String(replyTo.value(), StandardCharsets.UTF_8), null, null,
                        record.key(), body.getBytes(StandardCharsets.UTF_8), headers));
            });
            container = new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(Map.of(
                    "bootstrap.servers", bootstrap, "auto.offset.reset", "earliest",
                    "key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
                    "value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")), props);
            container.start();
        }

        @Override
        public void close() {
            container.stop();
            producers.destroy();
        }
    }
}
