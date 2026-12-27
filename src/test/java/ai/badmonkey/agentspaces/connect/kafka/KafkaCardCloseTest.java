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

import ai.badmonkey.agentspaces.connect.MaterializingAssetProvider.Change;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.RECEIVE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * F3 on the card (perf review item 2): a stop or a reconfigure closes the card's feed while a poll is in hand. Only the
 * records the sink took are committed; the rest stay for the group's next reader.
 */
@Timeout(120)
class KafkaCardCloseTest {

    private static EmbeddedKafkaKraftBroker broker;
    private static String bootstrap;
    private static KafkaProducer<String, byte[]> raw;

    @BeforeAll
    static void start() {
        broker = Kafkas.broker("card.close");
        bootstrap = broker.getBrokersAsString();
        raw = Kafkas.producer(bootstrap);
    }

    @AfterAll
    static void stop() {
        raw.close();
        broker.destroy();
    }

    private static KafkaConfig config() {
        return Kafkas.config(bootstrap, "cardclose").topic(KafkaConfig.Topic.of("card.close", KafkaFormat.STRING, RECEIVE)
                .offsetReset(KafkaConfig.OffsetReset.EARLIEST).autoStart(true)).build();
    }

    private static String state(KafkaAssetProvider provider) {
        return provider.statusRows().getFirst().get("state");
    }

    @Test
    void aRecordTheSinkNeverTookIsNotCommittedWhenTheFeedCloses() throws Exception {
        for (int i = 0; i < 5; i++) {
            Kafkas.produce(raw, "card.close", "k" + i, "v" + i);
        }
        KafkaConfig config = config();
        List<String> taken = new CopyOnWriteArrayList<>();
        AtomicReference<AutoCloseable> feed = new AtomicReference<>();
        AtomicReference<Thread> closer = new AtomicReference<>();
        KafkaAssetProvider provider = new KafkaAssetProvider(config, BrokerGuard.loopbackOnly(),
                "aspace-test-cardclose-reply-a", "data", InstantSource.system());
        try {
            provider.start();
            java.util.concurrent.CountDownLatch materialized = new java.util.concurrent.CountDownLatch(1);
            feed.set(provider.materialize(change -> {
                taken.add(change.row().get("value"));
                if (closer.get() == null) {
                    // the first record: the runtime closes the feed (a stop, or a new body) while the poll is in hand
                    try {
                        materialized.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    closer.set(Thread.ofVirtual().start(() -> {
                        try {
                            feed.get().close();
                        } catch (Exception e) {
                            throw new IllegalStateException(e);
                        }
                    }));
                    Kafkas.await("kafka.card-close.closing", () -> "stopped".equals(state(provider)),
                            () -> state(provider));
                }
            }));
            materialized.countDown();
            Kafkas.await("kafka.card-close.closer", () -> closer.get() != null, taken::toString);
            closer.get().join(Duration.ofSeconds(30));
            assertThat(closer.get().isAlive()).isFalse();
        } finally {
            provider.close();
        }
        assertThat(taken).containsExactly("v0");
        assertThat(Kafkas.committed(bootstrap, config.groupId(), "card.close"))
                .as("only the record the sink took is committed").isEqualTo(1);

        List<Change> next = new CopyOnWriteArrayList<>();
        KafkaAssetProvider again = new KafkaAssetProvider(config, BrokerGuard.loopbackOnly(),
                "aspace-test-cardclose-reply-a", "data", InstantSource.system());
        try {
            again.start();
            try (AutoCloseable f = again.materialize(next::add)) {
                Kafkas.await("kafka.card-close.redelivered", () -> next.size() >= 4, next::toString);
            }
        } finally {
            again.close();
        }
        assertThat(next).extracting(c -> c.row().get("value")).containsExactly("v1", "v2", "v3", "v4");
    }
}
