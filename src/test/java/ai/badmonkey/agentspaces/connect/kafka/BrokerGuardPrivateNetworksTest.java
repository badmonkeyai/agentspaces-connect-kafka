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

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The one broker-address rule (owner decision 2026-12-26): public brokers pass, a private broker passes only when the
 * administrator's {@code allowPrivate} lists its name or a range holding its address, loopback and metadata never do,
 * and every check resolves the name again, so a name that moves to an unlisted private address is refused.
 */
class BrokerGuardPrivateNetworksTest {

    private final Map<String, byte[][]> dns = new ConcurrentHashMap<>();
    private final List<BrokerGuard.AuditEvent> audit = new CopyOnWriteArrayList<>();
    private final BrokerGuard.Resolver resolver = host -> {
        byte[][] answer = dns.get(host);
        if (answer == null) {
            throw new UnknownHostException(host);
        }
        InetAddress[] out = new InetAddress[answer.length];
        for (int i = 0; i < answer.length; i++) {
            out[i] = InetAddress.getByAddress(host, answer[i]);
        }
        return out;
    };

    BrokerGuardPrivateNetworksTest() {
        dns.put("kafka-1.example.com", new byte[][]{{93, (byte) 184, (byte) 215, 14}});
        dns.put("inside.corp", new byte[][]{{10, 0, 0, 7}});
        dns.put("ranged.corp", new byte[][]{{10, 20, 3, 4}});
        dns.put("lab.corp", new byte[][]{{(byte) 192, (byte) 168, 1, 5}});
        dns.put("loop.example.com", new byte[][]{{127, 0, 0, 1}});
        dns.put("meta.example.com", new byte[][]{{(byte) 169, (byte) 254, (byte) 169, (byte) 254}});
    }

    private BrokerGuard.PrivateNetworks guard(String... allowPrivate) {
        return new BrokerGuard.PrivateNetworks(List.of(allowPrivate), "orders-kafka-dep", resolver, audit::add);
    }

    @Test
    void anEmptyListRefusesAPrivateBrokerAndAdmitsAPublicOne() throws Exception {
        BrokerGuard.PrivateNetworks guard = guard();
        guard.checkBootstrap(List.of("kafka-1.example.com:9093"));
        assertThatThrownBy(() -> guard.checkBootstrap(List.of("inside.corp:9093")))
                .isInstanceOf(BrokerGuard.Refused.class)
                .hasMessageContaining("10.0.0.7").hasMessageContaining("not on allowPrivate")
                .extracting(e -> ((BrokerGuard.Refused) e).rule()).isEqualTo("private-address");
        assertThat(audit).containsExactly(new BrokerGuard.AuditEvent("orders-kafka-dep", "refused", "bootstrap",
                "inside.corp:9093", "10.0.0.7", "private-address"));
    }

    @Test
    void aListedHostOrRangeIsAllowedAndAuditedOnce() throws Exception {
        BrokerGuard.PrivateNetworks guard = guard("inside.corp", "10.20.0.0/16");
        guard.checkBootstrap(List.of("inside.corp:9093", "ranged.corp:9093"));
        guard.checkAdvertised(List.of("inside.corp:9093", "ranged.corp:9094"));
        assertThat(guard.admits("ranged.corp", List.of(InetAddress.getByAddress(new byte[]{10, 20, 9, 9}))))
                .isTrue();
        assertThat(audit).containsExactly(
                new BrokerGuard.AuditEvent("orders-kafka-dep", "allowed-private", "bootstrap", "inside.corp:9093",
                        "10.0.0.7", "allowPrivate inside.corp"),
                new BrokerGuard.AuditEvent("orders-kafka-dep", "allowed-private", "bootstrap", "ranged.corp:9093",
                        "10.20.3.4", "allowPrivate 10.20.0.0/16"),
                new BrokerGuard.AuditEvent("orders-kafka-dep", "allowed-private", "lookup", "ranged.corp",
                        "10.20.9.9", "allowPrivate 10.20.0.0/16"));
    }

    @Test
    void anUnlistedPrivateHostIsRefused() {
        BrokerGuard.PrivateNetworks guard = guard("inside.corp", "10.20.0.0/16");
        assertThatThrownBy(() -> guard.checkAdvertised(List.of("inside.corp:9093", "lab.corp:9093")))
                .isInstanceOf(BrokerGuard.Refused.class).hasMessageContaining("broker lab.corp:9093 refused");
        assertThat(audit.getLast()).isEqualTo(new BrokerGuard.AuditEvent("orders-kafka-dep", "refused", "broker",
                "lab.corp:9093", "192.168.1.5", "private-address"));
    }

    @Test
    void aNameThatReResolvesToAnUnlistedPrivateAddressIsRefused() throws Exception {
        BrokerGuard.PrivateNetworks guard = guard("10.20.0.0/16");
        guard.checkBootstrap(List.of("ranged.corp:9093"));
        dns.put("ranged.corp", new byte[][]{{10, 99, 0, 1}});   // the name now answers outside the listed range
        assertThatThrownBy(() -> guard.checkAdvertised(List.of("ranged.corp:9093")))
                .isInstanceOf(BrokerGuard.Refused.class).hasMessageContaining("10.99.0.1");
        assertThat(guard.admits("ranged.corp", List.of(InetAddress.getByAddress(new byte[]{10, 99, 0, 1})))).isFalse();
        dns.put("ranged.corp", new byte[][]{{10, 20, 3, 4}, {10, 99, 0, 1}});   // one bad address among good ones
        assertThatThrownBy(() -> guard.checkBootstrap(List.of("ranged.corp:9093"))).isInstanceOf(BrokerGuard.Refused.class);
        assertThat(audit.stream().filter(e -> e.outcome().equals("refused")).count()).isEqualTo(3);
    }

    @Test
    void loopbackMetadataAndUnresolvedNamesAreRefusedWhateverTheList() {
        BrokerGuard.PrivateNetworks guard = guard("10.0.0.0/8", "loop.example.com", "meta.example.com");
        assertThatThrownBy(() -> guard.checkBootstrap(List.of("loop.example.com:9092")))
                .isInstanceOf(BrokerGuard.Refused.class).hasMessageContaining("a loopback address");
        assertThatThrownBy(() -> guard.checkBootstrap(List.of("meta.example.com:9092")))
                .isInstanceOf(BrokerGuard.Refused.class).hasMessageContaining("metadata");
        assertThatThrownBy(() -> guard.checkBootstrap(List.of("nowhere.corp:9092")))
                .isInstanceOf(BrokerGuard.Refused.class).extracting(e -> ((BrokerGuard.Refused) e).rule())
                .isEqualTo("unresolved");
    }

    @Test
    void theListTakesPrivateHostsAndRangesOnly() {
        assertThat(BrokerGuard.PrivateNetworks.parse(List.of(" Kafka.Corp. ", "10.1.0.0/16", "192.168.4.10", "fd00:1::/32")))
                .containsExactly("kafka.corp", "10.1.0.0/16", "192.168.4.10", "fd00:1::/32");
        assertThat(BrokerGuard.PrivateNetworks.parse(null)).isEmpty();
        for (String bad : List.of("0.0.0.0/0", "10.0.0.0/7", "127.0.0.0/8", "169.254.0.0/16", "8.8.8.0/24", "93.184.215.14",
                "kafka.corp:9093", "localhost", "10.0.0.0/33", "999.1.1.1", "user@host")) {
            assertThatThrownBy(() -> BrokerGuard.PrivateNetworks.parse(List.of(bad)), bad)
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(bad);
        }
    }
}
