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

import ai.badmonkey.agentspaces.api.ad.AssetCard;
import ai.badmonkey.agentspaces.api.ad.GroupAdvertisement;
import ai.badmonkey.agentspaces.api.space.ConflictStrategyType;
import ai.badmonkey.agentspaces.api.space.Lease;
import ai.badmonkey.agentspaces.api.space.Matchers;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.space.SpaceEvent;
import ai.badmonkey.agentspaces.api.space.Template;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.common.codec.CborCodec;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.connect.AssetInvocations;
import ai.badmonkey.agentspaces.connect.DataQueryEntries;
import ai.badmonkey.agentspaces.connect.DataSpaces;
import ai.badmonkey.agentspaces.discovery.AdCache;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import ai.badmonkey.agentspaces.peering.membership.GroupMembership;
import ai.badmonkey.agentspaces.peering.node.PeerNode;
import ai.badmonkey.agentspaces.space.local.LocalSpace;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.RECEIVE;
import static ai.badmonkey.agentspaces.connect.kafka.KafkaConfig.Op.SEND;
import static org.assertj.core.api.Assertions.assertThat;

/** The connector on a real peer, spaces and runtime, against an embedded KRaft broker (KC-03, KC-07). */
@Timeout(120)
class KafkaConnectorTest {

    private static final Duration WAIT = Duration.ofSeconds(20);
    private final GroupId group = GroupId.of("zKafkaIntegration");
    private final PeerIdentity identity = PeerIdentity.generate();
    private final InstantSource clock = InstantSource.system();

    private record Peer(PeerNode node, DiscoveryService discovery, Space data) implements AutoCloseable {
        @Override
        public void close() {
            node.close();
        }
    }

    private Peer peer() {
        PeerNode node = PeerNode.builder(identity).build();
        var advertisement = new GroupAdvertisement("aspace://" + group.value(), identity.peerId(), group,
                clock.instant(), Duration.ofDays(1), "Kafka integration", GroupAdvertisement.MembershipPolicy.INVITE,
                ConflictStrategyType.LEASE_RACE, GroupAdvertisement.GossipParameters.defaults());
        var joined = node.joinGroup(advertisement, GroupMembership.Config.defaults(), List.of());
        var codec = CborCodec.defaultCodec();
        var discovery = new DiscoveryService(joined, new AdCache(codec, clock), codec, identity.peerId());
        var data = DataSpaces.builder(joined, "data", identity, "kafka").settleWindow(Duration.ZERO).build();
        return new Peer(node, discovery, data);
    }

    @Test
    void receivedRecordsBecomeAssetChangesAndAnUngrantedOpIsRefused() throws Exception {
        EmbeddedKafkaKraftBroker broker = Kafkas.broker("live.in");
        // every operation but send: the runtime refuses send before the provider sees it
        Authorizer noSend = (peer, operation, scope) ->
                !(operation == Authorizer.Operation.CONNECTOR_INVOKE && scope.equals("live:send"));
        KafkaConfig config = Kafkas.config(broker.getBrokersAsString(), "live")
                .topic(KafkaConfig.Topic.of("live.in", KafkaFormat.JSON, SEND, RECEIVE)
                        .offsetReset(KafkaConfig.OffsetReset.EARLIEST))
                .build();
        try (Peer peer = peer(); KafkaProducer<String, byte[]> raw = Kafkas.producer(broker.getBrokersAsString())) {
            Space changes = LocalSpace.builder("changes", identity.agent("kafka")).build();
            List<DataQueryEntries.AssetChange> heard = new CopyOnWriteArrayList<>();
            var subscription = changes.notify(Template.of(DataQueryEntries.AssetChange.class)
                    .where("asset", Matchers.eq("live")), event -> {
                        if (event.kind() == SpaceEvent.Kind.WRITTEN) {
                            heard.add(event.entry());
                        }
                    }, Lease.of(Duration.ofMinutes(5)));
            try (KafkaConnector connector = new KafkaConnector(config, BrokerGuard.loopbackOnly(), peer.data(), changes,
                    peer.discovery(), identity, group, clock, noSend)) {
                connector.start();
                assertThat(KafkaConnector.invokeLease(config)).as("maxReplyWait PT20S + 31 s").isEqualTo(Duration.ofSeconds(51));
                AssetCard card = connector.provider().describeAssets(group, identity.peerId(), clock.instant())
                        .getFirst();
                assertThat(card.uri()).isEqualTo("kafka://test/live");
                assertThat(card.access()).containsEntry("invoke-ops", "pause,receive,reply,request,resume,send,status")
                        .containsEntry("effects.status", "read").containsEntry("effects.send", "write");
                assertThat(card.access().toString()).doesNotContain(broker.getBrokersAsString());

                var received = AssetInvocations.invoke(peer.data(), card, "receive", Map.of("topic", "live.in"), WAIT)
                        .get(25, TimeUnit.SECONDS);
                assertThat(received.ok()).as("%s", received).isTrue();
                assertThat(received.result()).containsEntry("space", "changes");
                Kafkas.produce(raw, "live.in", "dev-1", "{\"rssi\":-60}");
                Kafkas.await("kafka.connector.change", () -> !heard.isEmpty(), heard::toString);
                DataQueryEntries.AssetChange change = heard.getFirst();
                assertThat(change.key()).isEqualTo("live.in/0/0");
                assertThat(change.op()).isEqualTo("upsert");
                assertThat(change.servedBy()).isEqualTo("live");
                assertThat(change.row()).containsEntry("value", "{\"rssi\":-60}").containsEntry("key", "dev-1");

                var refused = AssetInvocations.invoke(peer.data(), card, "send",
                        Map.of("topic", "live.in", "value", "{}"), WAIT).get(25, TimeUnit.SECONDS);
                assertThat(refused.ok()).isFalse();
                assertThat(connector.provider().statusRows().getFirst()).containsEntry("sent", "0");
            } finally {
                subscription.close();
                broker.destroy();
            }
        }
    }
}
