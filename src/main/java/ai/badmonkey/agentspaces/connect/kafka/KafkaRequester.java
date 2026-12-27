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

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.requestreply.KafkaReplyTimeoutException;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;
import org.springframework.kafka.requestreply.RequestReplyFuture;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Request and reply over Kafka (srad/agentspaces-connect-kafka.md §3.4): {@link ReplyingKafkaTemplate} with Spring's
 * own random correlation, so a retry while the first request is pending cannot collide. Replicas of one deployment
 * share the reply topic: each has its own reply group and ignores a reply meant for another. A reply that arrives
 * after its request timed out is counted and dropped.
 */
public final class KafkaRequester implements AutoCloseable {

    /** A request that got no reply in time. */
    public static final class ReplyTimeout extends Exception {
        public ReplyTimeout(String message) {
            super(message);
        }
    }

    private final ReplyingKafkaTemplate<String, byte[], byte[]> template;
    private final ConcurrentMessageListenerContainer<String, byte[]> replies;
    private final BrokerGuard guard;
    private final String replyTopic;
    private final Map<String, AtomicLong> late = new java.util.concurrent.ConcurrentHashMap<>();
    /** The correlations of requests that timed out, with their topic, so a reply that comes later counts as late; bounded. */
    private final Map<String, String> timedOut = Collections.synchronizedMap(new LinkedHashMap<>(64, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
            return size() > 1000;
        }
    });
    private volatile boolean assigned;

    /**
     * @param config     the reply topic and the security
     * @param producers  the producer the requests go through
     * @param replyGroup this replica's reply group, {@code <groupId>-reply-<replica>}
     * @param guard      the broker guard; the reply container is built under it
     */
    public KafkaRequester(KafkaConfig config, ProducerFactory<String, byte[]> producers, String replyGroup,
                          BrokerGuard guard) {
        if (config.replyTopic().isEmpty()) {
            throw new IllegalArgumentException("no replyTopic: no topic allows request");
        }
        this.guard = guard;
        this.replyTopic = config.replyTopic();
        ContainerProperties props = new ContainerProperties(replyTopic);
        props.setGroupId(replyGroup);
        props.setPollTimeout(1000);
        props.setMissingTopicsFatal(false);
        props.setShutdownTimeout(5000);
        replies = new ConcurrentMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(
                KafkaClients.consumer(config, replyGroup, KafkaConfig.OffsetReset.LATEST, "-reply")), props);
        replies.setBeanName(KafkaClients.CONTAINER_THREAD + config.asset() + "-reply");
        replies.setAutoStartup(false);
        template = new ReplyingKafkaTemplate<>(producers, replies) {
            @Override
            protected void logLateArrival(ConsumerRecord<String, byte[]> record, Object correlationId) {
                Header h = record.headers().lastHeader(KafkaRecordRow.CORRELATION_ID);
                String topic = h == null ? null : timedOut.remove(Base64.getEncoder().encodeToString(h.value()));
                if (topic != null) {
                    late.computeIfAbsent(topic, t -> new AtomicLong()).incrementAndGet();
                }
                super.logLateArrival(record, correlationId);
            }
        };
        template.setSharedReplyTopic(true);
        template.setDefaultReplyTimeout(config.maxReplyWait());
        template.setAutoStartup(false);
    }

    public void start() {
        guard.building(() -> {
            template.start();
            return null;
        });
    }

    /** Replies to requests on a topic that arrived after their request timed out. */
    public long late(String topic) {
        AtomicLong n = late.get(topic);
        return n == null ? 0 : n.get();
    }

    public String replyTopic() {
        return replyTopic;
    }

    /**
     * Sends a request and waits for its reply.
     *
     * @param record  the request; the reply topic header is set here
     * @param timeout how long to wait for the reply, the send included
     * @return the reply
     * @throws ReplyTimeout       when no reply came in time
     * @throws ExecutionException when the broker refused the request
     */
    public ConsumerRecord<String, byte[]> request(ProducerRecord<String, byte[]> record, Duration timeout)
            throws ReplyTimeout, ExecutionException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        if (!assigned) {
            // a reply written before this replica's reply consumer holds its partitions would be missed (offset latest)
            assigned = template.waitForAssignment(timeout);
            if (!assigned) {
                throw new ReplyTimeout("the reply topic " + replyTopic + " was not assigned within " + timeout);
            }
        }
        record.headers().remove(KafkaRecordRow.REPLY_TOPIC);
        record.headers().add(KafkaRecordRow.REPLY_TOPIC, replyTopic.getBytes(StandardCharsets.UTF_8));
        Duration left = Duration.ofNanos(Math.max(1_000_000, deadline - System.nanoTime()));
        RequestReplyFuture<String, byte[], byte[]> future = template.sendAndReceive(record, left);
        try {
            return future.get(left.toMillis() + 1000, TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof KafkaReplyTimeoutException) {
                remember(record);
                throw new ReplyTimeout("no reply within " + timeout);
            }
            throw e;
        } catch (TimeoutException e) {
            remember(record);
            future.cancel(true);
            throw new ReplyTimeout("no reply within " + timeout);
        }
    }

    private void remember(ProducerRecord<String, byte[]> record) {
        Header h = record.headers().lastHeader(KafkaRecordRow.CORRELATION_ID);
        if (h != null) {
            timedOut.put(Base64.getEncoder().encodeToString(h.value()), record.topic());
        }
    }

    @Override
    public void close() {
        template.stop();
        template.destroy();
    }
}
