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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.RECEIVE;
import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.SEND;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * When the guard runs (the 2026-12-26 reviews): the brokers the cluster advertises are checked before any client dials
 * them, on the card and on a receiver used on its own, which also names its threads to the guard; and a name that does
 * not resolve is a failed round, not a refusal, so the card and the receiver recover on their own once it resolves.
 */
@Timeout(120)
class KafkaGuardOrderTest {

    private static EmbeddedKafkaKraftBroker broker;
    private static String bootstrap;

    @BeforeAll
    static void start() {
        broker = Kafkas.broker("order.in", "order.replies", "dns.in", "alone.in");
        bootstrap = broker.getBrokersAsString();
    }

    @AfterAll
    static void stop() {
        broker.destroy();
    }

    /** A loopback guard that records its calls; a test makes it answer unresolved, or refuse the advertised brokers. */
    static final class Recording implements BrokerGuard {
        final List<String> calls = new CopyOnWriteArrayList<>();
        final AtomicBoolean unresolved = new AtomicBoolean();
        final AtomicBoolean refuseAdvertised = new AtomicBoolean();
        private final BrokerGuard loopback = BrokerGuard.loopbackOnly();

        @Override
        public void checkBootstrap(List<String> hostPorts) throws Refused {
            calls.add("bootstrap");
            if (unresolved.get()) {
                throw new Refused("unresolved", "bootstrap " + hostPorts.getFirst() + " does not resolve");
            }
            loopback.checkBootstrap(hostPorts);
        }

        @Override
        public void checkAdvertised(List<String> hostPorts) throws Refused {
            calls.add("advertised");
            if (unresolved.get()) {
                throw new Refused("unresolved", "broker " + hostPorts.getFirst() + " does not resolve");
            }
            if (refuseAdvertised.get()) {
                throw new Refused("private-address", "broker " + hostPorts.getFirst() + " refused: it resolves to "
                        + "10.99.0.1, a private network address that is not on allowPrivate");
            }
            loopback.checkAdvertised(hostPorts);
        }

        @Override
        public void guardThreads(Set<String> threadPrefixes) {
            calls.add("threads " + new java.util.TreeSet<>(threadPrefixes));
        }

        @Override
        public <T> T building(java.util.function.Supplier<T> build) {
            calls.add("build");
            return build.get();
        }

        /** The clients built before the first advertised check: the admin client that asks for the list, only. */
        long buildsBeforeAdvertised() {
            int first = calls.indexOf("advertised");
            return (first < 0 ? calls : calls.subList(0, first)).stream().filter("build"::equals).count();
        }

        long builds() {
            return calls.stream().filter("build"::equals).count();
        }
    }

    private static KafkaConfig.Builder config(String asset) {
        return Kafkas.config(bootstrap, asset);
    }

    @Test
    void theCardChecksTheAdvertisedBrokersBeforeAnyClientDialsThem() {
        Recording guard = new Recording();
        guard.refuseAdvertised.set(true);
        KafkaConfig config = config("order").replyTopic("order.replies")
                .topic(KafkaConfig.Topic.of("order.in", KafkaFormat.STRING, SEND, RECEIVE).autoStart(true)).build();
        KafkaAssetProvider provider = new KafkaAssetProvider(config, guard, "aspace-test-order-reply", "data",
                InstantSource.system());
        try {
            provider.start();
            List<Change> changes = new CopyOnWriteArrayList<>();
            provider.materialize(changes::add);
            assertThat(provider.clusterState()).as("refused when start() returns").isEqualTo("refused");
            assertThat(provider.status().get("lastError")).contains("not on allowPrivate");
            assertThat(guard.builds()).as("only the admin client that read the advertised list: " + guard.calls)
                    .isEqualTo(1);
            assertThat(provider.receiving()).isEmpty();
            InvokeResult send = provider.invoke("order", "send", Map.of("topic", "order.in", "value", "x"), "inv-1");
            assertThat(send.error()).isEqualTo("target-error");
        } finally {
            provider.close();
        }
    }

    @Test
    void aReceiverOnItsOwnNamesItsThreadsAndChecksTheAdvertisedBrokersBeforeItsListenerDials() {
        Recording refusing = new Recording();
        refusing.refuseAdvertised.set(true);
        KafkaConfig config = config("alone").topic(KafkaConfig.Topic.of("alone.in", KafkaFormat.STRING, RECEIVE)).build();
        try (KafkaReceiver receiver = new KafkaReceiver(config, refusing)) {
            assertThatThrownBy(() -> receiver.subscribe("alone.in", record -> {
            })).isInstanceOf(IllegalStateException.class).hasMessageContaining("not on allowPrivate");
            assertThat(refusing.builds()).as(refusing.calls.toString()).isEqualTo(1);
        }
        Recording passing = new Recording();
        try (KafkaReceiver receiver = new KafkaReceiver(config, passing)) {
            KafkaReceiver.Subscription sub = receiver.subscribe("alone.in", record -> {
            });
            assertThat(sub.state()).isEqualTo(KafkaReceiver.State.RUNNING);
            assertThat(passing.calls).anyMatch(c -> c.startsWith("threads ") && c.contains(receiver.threadPrefix("alone.in")
                    .substring(0, receiver.threadPrefix("alone.in").length() - "alone.in".length())));
            assertThat(passing.buildsBeforeAdvertised()).as(passing.calls.toString()).isEqualTo(1);
            assertThat(passing.builds()).as("the admin, then the listener").isEqualTo(2);
        }
    }

    @Test
    void aNameThatDoesNotResolveIsAFailedRoundAndTheCardRecoversWhenItResolves() throws Exception {
        Recording guard = new Recording();
        guard.unresolved.set(true);
        KafkaConfig config = config("dns").topic(KafkaConfig.Topic.of("dns.in", KafkaFormat.STRING, SEND)).build();
        KafkaAssetProvider provider = new KafkaAssetProvider(config, guard, "aspace-test-dns-reply", "data",
                InstantSource.system());
        try {
            provider.start();
            assertThat(provider.clusterState()).isNotEqualTo("refused");
            assertThat(provider.status().get("lastError")).contains("does not resolve");
            InvokeResult early = provider.invoke("dns", "send", Map.of("topic", "dns.in", "value", "x"), "inv-early");
            assertThat(early.error()).isEqualTo("target-error");
            guard.unresolved.set(false);   // the name resolves again: no new config
            Kafkas.await("kafka.dns.recovered", () -> "running".equals(provider.clusterState())
                    && provider.invoke("dns", "send", Map.of("topic", "dns.in", "value", "x"), "inv-" + System.nanoTime()).ok(),
                    () -> provider.status().toString());
            guard.unresolved.set(true);   // a blip while running: rounds fail, the clients stay
            long before = guard.calls.size();
            Kafkas.await("kafka.dns.blip", () -> guard.calls.subList((int) before, guard.calls.size()).stream()
                    .filter("bootstrap"::equals).count() >= 2, () -> provider.status().toString());
            assertThat(provider.clusterState()).isNotEqualTo("refused");
            guard.unresolved.set(false);
            Kafkas.await("kafka.dns.blip-over", () -> "running".equals(provider.clusterState()),
                    () -> provider.status().toString());
            assertThat(provider.invoke("dns", "send", Map.of("topic", "dns.in", "value", "y"), "inv-after").ok()).isTrue();
        } finally {
            provider.close();
        }
    }

    @Test
    void aReceiverWhoseBootstrapDoesNotResolveYetStartsItsListenerOnceItDoes() {
        Recording guard = new Recording();
        guard.unresolved.set(true);
        KafkaConfig config = config("alone2").topic(KafkaConfig.Topic.of("alone.in", KafkaFormat.STRING, RECEIVE)).build();
        try (KafkaReceiver receiver = new KafkaReceiver(config, guard)) {
            KafkaReceiver.Subscription sub = receiver.subscribe("alone.in", record -> {
            });
            assertThat(sub.state()).isEqualTo(KafkaReceiver.State.STOPPED);
            assertThat(receiver.reachability().state()).isNotEqualTo("refused");
            guard.unresolved.set(false);
            Kafkas.await("kafka.dns.receiver-started", () -> sub.state() == KafkaReceiver.State.RUNNING,
                    () -> receiver.reachability().toString());
        }
    }
}
