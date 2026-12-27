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
import ai.badmonkey.agentspaces.measure.Measurement;
import ai.badmonkey.agentspaces.measure.Wait;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.RECEIVE;
import static org.assertj.core.api.Assertions.assertThat;

/** The embeddable receiver: back-pressure and commit order (KC-04), the rate cap under a flood (KC-11). */
@Timeout(120)
class KafkaReceiverTest {

    private static EmbeddedKafkaKraftBroker broker;
    private static String bootstrap;
    private static KafkaProducer<String, byte[]> raw;

    @BeforeAll
    static void start() {
        broker = Kafkas.broker("held.in", "rated.in", "hold.in", "moved.in", "closing.in", "group.a", "group.b");
        bootstrap = broker.getBrokersAsString();
        raw = Kafkas.producer(bootstrap);
    }

    @AfterAll
    static void stop() {
        raw.close();
        broker.destroy();
    }

    private static KafkaConfig config(String asset, KafkaConfig.Topic topic) {
        return Kafkas.config(bootstrap, asset).topic(topic.offsetReset(KafkaConfig.OffsetReset.EARLIEST)).build();
    }

    /** Hold: a handler that cannot read a record yet commits nothing and pauses; resume delivers the same record again. */
    @Test
    void aHeldRecordStaysUncommittedWhilePausedAndComesAgainOnResume() throws Exception {
        KafkaConfig config = config("hold", KafkaConfig.Topic.of("hold.in", KafkaFormat.STRING, RECEIVE));
        java.util.concurrent.atomic.AtomicBoolean ready = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.List<String> seen = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        AtomicInteger holds = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            Kafkas.produce(raw, "hold.in", "k" + i, "v" + i);
        }
        try (KafkaReceiver receiver = new KafkaReceiver(config, BrokerGuard.loopbackOnly())) {
            KafkaReceiver.Subscription sub = receiver.subscribe("hold.in", record -> {
                if (!ready.get()) {
                    holds.incrementAndGet();
                    throw new KafkaReceiver.Hold("not ready");
                }
                seen.add(new String(record.value(), java.nio.charset.StandardCharsets.UTF_8));
            });
            Kafkas.await("kafka.hold.paused", () -> holds.get() >= 1 && sub.state() == KafkaReceiver.State.PAUSED, () -> "holds " + holds.get() + ", " + sub.state());
            int heldAt = holds.get();
            assertThat(Kafkas.committed(bootstrap, config.groupId(), "hold.in")).as("nothing is committed while held").isEqualTo(-1);
            assertThat(seen).isEmpty();
            assertThat(sub.counters().failed()).isZero();
            ready.set(true);
            sub.resume();
            Kafkas.await("kafka.hold.resumed", () -> seen.size() == 3, () -> "seen " + seen);
            assertThat(seen).containsExactly("v0", "v1", "v2");
            assertThat(holds.get()).as("a paused consumer fetched nothing more while held").isLessThanOrEqualTo(heldAt + 1);
            Kafkas.await("kafka.hold.committed", () -> {
                try {
                    return Kafkas.committed(bootstrap, config.groupId(), "hold.in") == 3;
                } catch (Exception e) {
                    return false;
                }
            }, () -> "seen " + seen);
            assertThat(sub.counters().failed()).isZero();
        }
    }

    /**
     * F3 (perf review item 2): a subscription closed in the middle of a poll. The container still hands the rest of the
     * poll to the listener; those records were never handled, so their offsets must not be committed, and the group's
     * next consumer reads them.
     */
    @Test
    void aRecordNoHandlerSawIsNotCommittedWhenTheSubscriptionCloses() throws Exception {
        KafkaConfig config = config("closing", KafkaConfig.Topic.of("closing.in", KafkaFormat.STRING, RECEIVE));
        for (int i = 0; i < 5; i++) {
            Kafkas.produce(raw, "closing.in", "k" + i, "v" + i);
        }
        java.util.List<String> handled = new java.util.concurrent.CopyOnWriteArrayList<>();
        java.util.concurrent.atomic.AtomicReference<Thread> closer = new java.util.concurrent.atomic.AtomicReference<>();
        try (KafkaReceiver receiver = new KafkaReceiver(config, BrokerGuard.loopbackOnly())) {
            java.util.concurrent.atomic.AtomicReference<KafkaReceiver.Subscription> sub =
                    new java.util.concurrent.atomic.AtomicReference<>();
            CountDownLatch subscribed = new CountDownLatch(1);
            sub.set(receiver.subscribe("closing.in", record -> {
                handled.add(new String(record.value(), java.nio.charset.StandardCharsets.UTF_8));
                if (closer.get() == null) {
                    // the first record: a stop or a reconfigure closes the subscription while the poll is in hand
                    assertThat(subscribed.await(30, TimeUnit.SECONDS)).isTrue();
                    closer.set(Thread.ofVirtual().start(() -> sub.get().close()));
                    Kafkas.await("kafka.close.closing", () -> sub.get().state() == KafkaReceiver.State.STOPPED,
                            () -> String.valueOf(sub.get().state()));
                }
            }));
            subscribed.countDown();
            Kafkas.await("kafka.close.closer-started", () -> closer.get() != null, handled::toString);
            closer.get().join(Duration.ofSeconds(30));
            assertThat(closer.get().isAlive()).isFalse();
        }
        assertThat(handled).containsExactly("v0");
        assertThat(Kafkas.committed(bootstrap, config.groupId(), "closing.in"))
                .as("only the handled record is committed").isEqualTo(1);
        java.util.List<String> next = new java.util.concurrent.CopyOnWriteArrayList<>();
        try (KafkaReceiver again = new KafkaReceiver(config, BrokerGuard.loopbackOnly())) {
            again.subscribe("closing.in", record -> next.add(new String(record.value(),
                    java.nio.charset.StandardCharsets.UTF_8)));
            Kafkas.await("kafka.close.redelivered", () -> next.size() >= 4, next::toString);
        }
        assertThat(next).containsExactly("v1", "v2", "v3", "v4");
    }

    /**
     * Perf review item 5 (S4): two receive topics in the deployment's one group. Each consumer has its own client id, and
     * the group rebalances cooperatively, so starting the second topic does not revoke the first topic's partition.
     */
    @Test
    void consumersOfOneGroupHaveTheirOwnClientIdsAndRebalanceCooperatively() throws Exception {
        KafkaConfig config = Kafkas.config(bootstrap, "grouped")
                .topic(KafkaConfig.Topic.of("group.a", KafkaFormat.STRING, RECEIVE))
                .topic(KafkaConfig.Topic.of("group.b", KafkaFormat.STRING, RECEIVE)).build();
        try (KafkaReceiver receiver = new KafkaReceiver(config, BrokerGuard.loopbackOnly());
             org.apache.kafka.clients.admin.Admin admin = org.apache.kafka.clients.admin.Admin.create(
                     java.util.Map.of("bootstrap.servers", bootstrap))) {
            receiver.subscribe("group.a", record -> {
            });
            receiver.subscribe("group.b", record -> {
            });
            java.util.function.Supplier<org.apache.kafka.clients.admin.ConsumerGroupDescription> group = () -> {
                try {
                    return admin.describeConsumerGroups(java.util.List.of(config.groupId())).all()
                            .get(10, TimeUnit.SECONDS).get(config.groupId());
                } catch (Exception e) {
                    return null;
                }
            };
            Kafkas.await("kafka.group.stable", () -> {
                var g = group.get();
                return g != null && g.groupState() == org.apache.kafka.common.GroupState.STABLE && g.members().size() == 2
                        && g.members().stream().allMatch(m -> !m.assignment().topicPartitions().isEmpty());
            }, () -> String.valueOf(group.get()));
            var described = group.get();
            assertThat(described.partitionAssignor()).isEqualTo("cooperative-sticky");
            assertThat(described.members()).extracting(m -> m.clientId()).doesNotHaveDuplicates()
                    .allSatisfy(id -> assertThat(id).startsWith(config.clientId() + "-consumer-group."));
        }
    }

    @Test
    void offsetsCommitOnlyAfterTheHandlerReturns() throws Exception {
        KafkaConfig config = config("held", KafkaConfig.Topic.of("held.in", KafkaFormat.STRING, RECEIVE));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger handled = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            Kafkas.produce(raw, "held.in", "k" + i, "v" + i);
        }
        try (KafkaReceiver receiver = new KafkaReceiver(config, BrokerGuard.loopbackOnly())) {
            receiver.subscribe("held.in", record -> {
                entered.countDown();
                assertThat(release.await(30, TimeUnit.SECONDS)).isTrue();
                handled.incrementAndGet();
            });
            assertThat(entered.await(30, TimeUnit.SECONDS)).isTrue();
            assertThat(Kafkas.committed(bootstrap, config.groupId(), "held.in"))
                    .as("nothing is committed while the handler holds the first record").isEqualTo(-1);
            release.countDown();
            Kafkas.await("kafka.commit.after-sink", () -> {
                try {
                    return Kafkas.committed(bootstrap, config.groupId(), "held.in") == 3;
                } catch (Exception e) {
                    return false;
                }
            }, () -> "handled " + handled.get());
            assertThat(handled.get()).isEqualTo(3);
        }
    }

    @Test
    void pastTheRateCapTheListenerWaitsForTheBudget() throws Exception {
        int perSecond = 20;
        int records = 60;
        KafkaConfig config = config("rated", KafkaConfig.Topic.of("rated.in", KafkaFormat.STRING, RECEIVE)
                .maxPerSecond(perSecond));
        for (int i = 0; i < records; i++) {
            Kafkas.produce(raw, "rated.in", "k" + i, "v" + i);
        }
        AtomicInteger handled = new AtomicInteger();
        AtomicLong first = new AtomicLong();
        try (KafkaReceiver receiver = new KafkaReceiver(config, BrokerGuard.loopbackOnly())) {
            KafkaReceiver.Subscription s = receiver.subscribe("rated.in", record -> {
                first.compareAndSet(0, System.nanoTime());
                handled.incrementAndGet();
            });
            Measurement took = Measure.await("kafka.receive.rate-capped", Duration.ofSeconds(60),
                    () -> handled.get() == records, Wait.with().diagnostics(() -> "handled " + handled.get()));
            long elapsed = System.nanoTime() - first.get();
            // a full bucket of 20 goes at once; the other 40 wait for the budget at 20 a second: 2 s at least
            long floor = Duration.ofSeconds((records - perSecond) / perSecond).toNanos() * 9 / 10;
            assertThat(elapsed).as("measured %s", took).isGreaterThanOrEqualTo(floor);
            assertThat(s.counters().throttled()).isPositive();
            assertThat(s.counters().received()).isEqualTo(records);
        }
    }

    /**
     * The guard runs at connect and at reconnect (owner decision 2026-12-26): a refused bootstrap starts no listener,
     * and once the bootstrap's name stops passing (it re-resolves to an address the list does not hold) the next probe
     * round refuses it and stops the listeners.
     */
    @Test
    void theBootstrapIsCheckedAtSubscribeAndAgainAtEveryProbe() {
        java.util.concurrent.atomic.AtomicBoolean moved = new java.util.concurrent.atomic.AtomicBoolean(true);
        BrokerGuard loopback = BrokerGuard.loopbackOnly();
        BrokerGuard rebinding = new BrokerGuard() {
            @Override
            public void checkBootstrap(java.util.List<String> hostPorts) throws Refused {
                if (moved.get()) {
                    throw new Refused("private-address", "bootstrap " + hostPorts.getFirst() + " refused: it resolves to "
                            + "10.99.0.1, a private network address that is not on allowPrivate");
                }
                loopback.checkBootstrap(hostPorts);
            }

            @Override
            public void checkAdvertised(java.util.List<String> hostPorts) throws Refused {
                loopback.checkAdvertised(hostPorts);
            }
        };
        KafkaConfig config = config("moved", KafkaConfig.Topic.of("moved.in", KafkaFormat.STRING, RECEIVE));
        try (KafkaReceiver receiver = new KafkaReceiver(config, rebinding)) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> receiver.subscribe("moved.in", record -> {
            })).isInstanceOf(IllegalStateException.class).hasMessageContaining("not on allowPrivate");
            assertThat(receiver.subscriptions()).isEmpty();
            moved.set(false);
            KafkaReceiver.Subscription sub = receiver.subscribe("moved.in", record -> {
            });
            Kafkas.await("kafka.guard.running", () -> "running".equals(receiver.reachability().state()),
                    () -> receiver.reachability().toString());
            moved.set(true);
            Kafkas.await("kafka.guard.reprobe-refused", () -> "refused".equals(receiver.reachability().state()),
                    () -> receiver.reachability().toString());
            assertThat(receiver.reachability().lastError()).contains("not on allowPrivate");
            Kafkas.await("kafka.guard.listener-stopped", () -> sub.state() == KafkaReceiver.State.STOPPED,
                    () -> String.valueOf(sub.state()));
        }
    }
}
