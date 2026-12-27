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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * The cluster's reachability and the receive topics' lag, from an admin client every {@code probeEvery}
 * (srad/agentspaces-connect-kafka.md §3.5). Three failed rounds make the cluster {@code unreachable}; the next answer
 * makes it {@code running} again, with no restart, since the clients reconnect on their own backoff. Every round
 * checks the bootstrap and the brokers the cluster advertises against the {@link BrokerGuard}, each resolved again:
 * a refusal makes it {@code refused} and the owner stops its clients. A name that does not resolve is a failed round,
 * not a refusal, so a DNS blip recovers on its own. The owner starts its clients only after a round has checked the
 * advertised brokers ({@link #whenChecked}).
 */
final class ClusterWatch implements AutoCloseable {

    enum State {
        STARTING, RUNNING, UNREACHABLE, REFUSED;

        String wire() {
            return name().toLowerCase(java.util.Locale.ROOT);
        }
    }

    static final int FAILURES_TO_UNREACHABLE = 3;

    private final KafkaConfig config;
    private final BrokerGuard guard;
    private final java.util.function.Supplier<Collection<String>> receiveTopics;
    private final Consumer<String> onRefused;
    private final Object lock = new Object();
    private volatile State state = State.STARTING;
    private volatile String lastError = "";
    private volatile Map<String, Long> lags = Map.of();
    private volatile long rounds;
    private volatile Runnable onChecked;
    private volatile boolean checked;
    private int failures;
    private Admin admin;
    private Thread loop;
    private volatile boolean closed;

    ClusterWatch(KafkaConfig config, BrokerGuard guard, java.util.function.Supplier<Collection<String>> receiveTopics,
                 Consumer<String> onRefused) {
        this.config = config;
        this.guard = guard;
        this.receiveTopics = receiveTopics;
        this.onRefused = onRefused;
    }

    void start() {
        loop = Thread.ofVirtual().name("aspace-kafka-watch-" + config.asset()).start(this::run);
    }

    State state() {
        return state;
    }

    String lastError() {
        return lastError;
    }

    /** The lag of each receive topic at the last round, summed over its partitions; absent when unknown. */
    Map<String, Long> lags() {
        return lags;
    }

    long rounds() {
        return rounds;
    }

    /** Whether a round has passed: the cluster answered and its advertised brokers were checked. */
    boolean checked() {
        return checked;
    }

    /** Told after each round that ends {@code running}: the advertised brokers were checked, so clients may dial. */
    void whenChecked(Runnable onChecked) {
        this.onChecked = onChecked;
    }

    /**
     * Runs one round now, on the caller's thread (the owner's first round before any client dials, a test, or a status
     * that wants a fresh answer). The owner's callbacks run after the round's lock is released.
     */
    void probe() {
        String refusedNow = null;
        boolean running;
        synchronized (lock) {
            if (closed || state == State.REFUSED) {
                return;
            }
            try {
                checkBootstrap();
                if (admin == null) {
                    admin = guard.building(() -> Admin.create(KafkaClients.admin(config)));
                }
                Collection<Node> nodes = admin.describeCluster().nodes().get(timeoutMs(), TimeUnit.MILLISECONDS);
                List<String> advertised = new ArrayList<>();
                for (Node n : nodes) {
                    advertised.add(n.host() + ":" + n.port());
                }
                guard.checkAdvertised(advertised);
                failures = 0;
                try {
                    lags = lags(admin);
                } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
                    // a receive topic that does not exist yet, or a slow answer: the cluster answered; keep the last lags
                }
                state = State.RUNNING;
                lastError = "";
                checked = true;
            } catch (BootstrapRefused b) {
                refusedNow = refusal("the bootstrap", b.refused);
            } catch (BrokerGuard.Refused r) {
                refusedNow = refusal("an advertised broker", r);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                failed("the cluster did not answer: " + rootMessage(e));
            } finally {
                rounds++;
            }
            running = state == State.RUNNING;
        }
        if (refusedNow != null) {
            onRefused.accept(refusedNow);
        } else if (running && onChecked != null) {
            onChecked.run();
        }
    }

    /**
     * A refusal: a name that does not resolve is a failed round, since a lookup that fails now may answer at the next
     * round (a DNS restart); only an address that resolved and broke a rule refuses. Answers the refusal, or null.
     */
    private String refusal(String what, BrokerGuard.Refused r) {
        if ("unresolved".equals(r.rule())) {
            failed(what + " does not resolve: " + r.getMessage());
            return null;
        }
        state = State.REFUSED;
        lastError = what + " was refused (" + r.rule() + "): " + r.getMessage();
        closeAdmin();
        return lastError;
    }

    private void failed(String why) {
        failures++;
        lastError = why;
        // a fresh admin client bootstraps again: one whose first bootstrap failed may keep timing out after the
        // brokers come back, so the next round asks with a new one
        closeAdmin();
        if (failures >= FAILURES_TO_UNREACHABLE) {
            state = State.UNREACHABLE;
        }
    }

    /**
     * Resolves and judges the bootstrap again each round (owner decision 2026-12-26): the clients resolve it again when
     * they reconnect, so a name that moved to a refused address stops them at the next round.
     */
    private void checkBootstrap() throws BootstrapRefused {
        try {
            guard.checkBootstrap(config.bootstrap());
        } catch (BrokerGuard.Refused r) {
            throw new BootstrapRefused(r);
        }
    }

    private static final class BootstrapRefused extends Exception {
        private final transient BrokerGuard.Refused refused;

        BootstrapRefused(BrokerGuard.Refused refused) {
            super(refused.getMessage(), refused, false, false);
            this.refused = refused;
        }
    }

    private long timeoutMs() {
        return Math.max(2000, Math.min(5000, config.probeEvery().toMillis()));
    }

    private Map<String, Long> lags(Admin admin) throws Exception {
        Collection<String> topics = receiveTopics.get();
        if (topics.isEmpty()) {
            return Map.of();
        }
        Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(config.groupId())
                .partitionsToOffsetAndMetadata().get(timeoutMs(), TimeUnit.MILLISECONDS);
        Map<String, TopicDescription> described = admin.describeTopics(topics).allTopicNames()
                .get(timeoutMs(), TimeUnit.MILLISECONDS);
        Map<TopicPartition, OffsetSpec> ends = new HashMap<>();
        described.forEach((name, d) -> {
            for (TopicPartitionInfo p : d.partitions()) {
                ends.put(new TopicPartition(name, p.partition()), OffsetSpec.latest());
            }
        });
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest = admin.listOffsets(ends).all()
                .get(timeoutMs(), TimeUnit.MILLISECONDS);
        Map<String, Long> out = new HashMap<>();
        latest.forEach((tp, info) -> {
            OffsetAndMetadata c = committed.get(tp);
            long lag = c == null ? info.offset() : Math.max(0, info.offset() - c.offset());
            out.merge(tp.topic(), lag, Long::sum);
        });
        return Map.copyOf(out);
    }

    private void run() {
        while (!closed) {
            probe();
            if (state == State.REFUSED) {
                return;
            }
            try {
                Thread.sleep(config.probeEvery());
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private void closeAdmin() {
        if (admin != null) {
            try {
                admin.close(java.time.Duration.ofSeconds(2));
            } catch (RuntimeException ignored) {
                // closing
            }
            admin = null;
        }
    }

    static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        return t.getClass().getSimpleName() + (t.getMessage() == null ? "" : ": " + t.getMessage());
    }

    @Override
    public void close() {
        closed = true;
        if (loop != null) {
            loop.interrupt();
        }
        synchronized (lock) {
            closeAdmin();
        }
    }

    @Override
    public String toString() {
        return "ClusterWatch[" + Objects.toString(state) + "]";
    }
}
