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

import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.api.spi.Authorizer;
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.connect.ConnectorRuntime;
import ai.badmonkey.agentspaces.discovery.DiscoveryService;
import ai.badmonkey.agentspaces.identity.PeerIdentity;

import java.time.Duration;
import java.time.InstantSource;
import java.util.Objects;

/**
 * The Kafka connector: one card served from a peer (srad/agentspaces-connect-kafka.md §3.1). It wires a
 * {@link KafkaAssetProvider} into a {@link ConnectorRuntime} over the data space (queries and invocations) and the
 * change space (received records), with a required {@link Authorizer} and a required {@link BrokerGuard}, so no
 * host runs open by omission. It dials out only and listens on no port.
 */
public final class KafkaConnector implements AutoCloseable {

    private final KafkaAssetProvider provider;
    private final ConnectorRuntime runtime;
    private boolean started;
    private boolean closed;

    /**
     * @param config     the card's settings
     * @param guard      which brokers the clients may reach
     * @param data       the space queries, invocations and answers flow through
     * @param changes    the space received records are written into, each leased for the card's freshness
     * @param authorizer who may query and invoke; required
     */
    public KafkaConnector(KafkaConfig config, BrokerGuard guard, Space data, Space changes, DiscoveryService discovery,
                          PeerIdentity identity, GroupId group, InstantSource clock, Authorizer authorizer) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(authorizer, "an explicit authorizer is required");
        provider = new KafkaAssetProvider(config, guard, replyGroup(config, identity), changes.name(), clock);
        runtime = new ConnectorRuntime(data, changes, discovery, identity, config.asset(), provider, group, clock,
                config.freshness()).authorizer(authorizer).invokeLease(invokeLease(config));
    }

    /** This replica's reply group: the deployment's group, {@code -reply-}, and the peer's short id. */
    public static String replyGroup(KafkaConfig config, PeerIdentity identity) {
        String peer = identity.peerId().value().replaceAll("[^A-Za-z0-9]", "");
        return config.groupId() + "-reply-" + peer.substring(0, Math.min(12, peer.length()));
    }

    /** The invocation claim's lease: above the longest wait an operation makes, plus 30 s, so it never lapses mid-wait. */
    public static Duration invokeLease(KafkaConfig config) {
        Duration longest = config.maxReplyWait().compareTo(config.sendWait()) >= 0 ? config.maxReplyWait()
                : config.sendWait();
        return longest.plusSeconds(31);
    }

    public KafkaAssetProvider provider() {
        return provider;
    }

    public ConnectorRuntime runtime() {
        return runtime;
    }

    /** Builds the clients, then serves the card and starts the topics marked {@code autoStart}. */
    public synchronized void start() {
        if (started || closed) {
            throw new IllegalStateException("connector already started or closed");
        }
        started = true;
        try {
            provider.start();
            runtime.start();
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            runtime.close();
        } finally {
            provider.close();
        }
    }
}
