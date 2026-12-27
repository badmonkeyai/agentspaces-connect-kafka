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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.RECEIVE;
import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.SEND;
import static org.assertj.core.api.Assertions.assertThat;

/** The cluster down, then up, with no restart (KC-10), and a guard that refuses the bootstrap or a broker. */
@Timeout(120)
class KafkaReachabilityTest {

    @Test
    void aBrokerDownIsUnreachableThenRunningOnceItAnswersWithNoRestart() throws Exception {
        try (Relay relay = new Relay()) {
            KafkaConfig config = Kafkas.config("localhost:" + relay.port(), "late")
                    .topic(KafkaConfig.Topic.of("late.in", KafkaFormat.STRING, SEND, RECEIVE)).build();
            KafkaAssetProvider provider = new KafkaAssetProvider(config, BrokerGuard.loopbackOnly(), "late-reply", "data",
                    InstantSource.system());
            provider.start();
            EmbeddedKafkaKraftBroker broker = null;
            try {
                Kafkas.await("kafka.reach.unreachable", () -> provider.clusterState().equals("unreachable"),
                        provider::clusterState);
                InvokeResult down = provider.invoke("late", "send", Map.of("topic", "late.in", "value", "x"), "inv-down");
                assertThat(down.error()).isEqualTo("target-error");
                assertThat(down.result()).containsEntry("rule", "broker");
                assertThat(provider.status()).containsEntry("cluster", "unreachable");
                assertThat(provider.status().get("lastError")).contains("did not answer");

                broker = Kafkas.broker("late.in");
                relay.to(broker.getBrokersAsString());
                Kafkas.await("kafka.reach.running", () -> provider.clusterState().equals("running"),
                        () -> provider.status().toString());
                InvokeResult up = provider.invoke("late", "send", Map.of("topic", "late.in", "value", "x"), "inv-up");
                assertThat(up.ok()).as("%s", up).isTrue();
            } finally {
                provider.close();
                if (broker != null) {
                    broker.destroy();
                }
            }
        }
    }

    @Test
    void aRefusedBootstrapOpensNoSocketAndEveryWriteSaysRefused() throws Exception {
        try (ServerSocket listener = new ServerSocket(0)) {
            listener.setSoTimeout(1500);
            KafkaConfig config = Kafkas.config("localhost:" + listener.getLocalPort(), "fenced")
                    .topic(KafkaConfig.Topic.of("fenced.in", KafkaFormat.STRING, SEND)).build();
            List<String> asked = new ArrayList<>();
            BrokerGuard refuseAll = new BrokerGuard() {
                @Override
                public void checkBootstrap(List<String> hostPorts) throws Refused {
                    asked.addAll(hostPorts);
                    throw new Refused("allowlist", hostPorts + " is not on the allowlist");
                }

                @Override
                public void checkAdvertised(List<String> hostPorts) throws Refused {
                    throw new Refused("allowlist", "never asked");
                }
            };
            KafkaAssetProvider provider = new KafkaAssetProvider(config, refuseAll, "r", "data", InstantSource.system());
            provider.start();
            try {
                assertThat(asked).containsExactly("localhost:" + listener.getLocalPort());
                assertThat(provider.clusterState()).isEqualTo("refused");
                InvokeResult send = provider.invoke("fenced", "send", Map.of("topic", "fenced.in", "value", "x"), "i");
                assertThat(send.error()).isEqualTo("target-error");
                assertThat(send.result()).containsEntry("rule", "guard");
                assertThat(provider.invoke("fenced", "status", Map.of(), "s").result()).containsEntry("cluster", "refused");
                boolean connected;
                try (var ignored = listener.accept()) {
                    connected = true;
                } catch (SocketTimeoutException e) {
                    connected = false;
                }
                assertThat(connected).as("no client dialled the refused bootstrap").isFalse();
            } finally {
                provider.close();
            }
        }
    }

    @Test
    void anAdvertisedBrokerTheGuardRefusesStopsTheClients() throws Exception {
        EmbeddedKafkaKraftBroker broker = Kafkas.broker("advertised.in");
        Set<String> threads = new java.util.concurrent.ConcurrentSkipListSet<>();
        BrokerGuard bootstrapOnly = new BrokerGuard() {
            @Override
            public void checkBootstrap(List<String> hostPorts) {
            }

            @Override
            public void checkAdvertised(List<String> hostPorts) throws Refused {
                throw new Refused("allowlist", "broker " + hostPorts + " is not on the allowlist");
            }

            @Override
            public void guardThreads(Set<String> prefixes) {
                threads.addAll(prefixes);
            }
        };
        KafkaConfig config = Kafkas.config(broker.getBrokersAsString(), "adv")
                .topic(KafkaConfig.Topic.of("advertised.in", KafkaFormat.STRING, SEND)).build();
        KafkaAssetProvider provider = new KafkaAssetProvider(config, bootstrapOnly, "adv-reply", "data",
                InstantSource.system());
        try {
            provider.start();
            Kafkas.await("kafka.reach.refused", () -> provider.clusterState().equals("refused"),
                    provider::clusterState);
            assertThat(provider.status().get("lastError")).contains("advertised broker was refused (allowlist)");
            assertThat(provider.invoke("adv", "send", Map.of("topic", "advertised.in", "value", "x"), "i").result())
                    .containsEntry("rule", "guard");
            assertThat(threads).contains("kafka-producer-network-thread | aspace-kafka-adv",
                    "kafka-admin-client-thread | aspace-kafka-adv-admin", "aspace-kafka-adv-",
                    "kafka-coordinator-heartbeat-thread | aspace-test-adv");
        } finally {
            provider.close();
            broker.destroy();
        }
    }
}
