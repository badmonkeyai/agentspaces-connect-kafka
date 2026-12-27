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
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.event.ConsumerPausedEvent;
import org.springframework.kafka.event.ConsumerResumedEvent;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The in-process consumer (srad/agentspaces-connect-kafka.md §3.1, §3.3, §3.5): one listener container per topic, in
 * the deployment's one consumer group, that hands each record to a {@link RecordHandler} on the container's thread.
 * The card uses it to write records into a space; a host that must keep raw records in its own heap (for example,
 * an intake that hashes device ids before anything leaves the process) embeds it directly.
 *
 * <ul>
 *   <li>A value over the topic's {@code maxValueBytes} is skipped and counted; a handler that throws
 *       {@link KafkaFormat.Malformed} skips its record, counted. Neither blocks the partition.</li>
 *   <li>Past the topic's {@code maxPerSecond} the listener waits on its own thread until the budget refills, so the
 *       poll loop slows and no queue grows.</li>
 *   <li>Offsets are committed per poll ({@code AckMode.BATCH}) after the handler returned for every record. A record
 *       the handler never saw is never committed: once a subscription closes, the rest of the poll is sought back,
 *       not acknowledged, so the next consumer of the group reads it.</li>
 *   <li>A handler that throws {@link Hold} commits nothing: the record stays uncommitted, the subscription pauses,
 *       and {@link Subscription#resume()} delivers it again (a host that cannot read it yet, such as an intake
 *       still waiting for the key it decrypts with). It is never retried to failure or skipped.</li>
 *   <li>A handler that throws anything else is retried three times (1 s, then doubling), then the record is counted
 *       as failed and, when the topic names one, published to its dead-letter topic.</li>
 * </ul>
 */
public final class KafkaReceiver implements AutoCloseable {

    /** Handles one received record on the listener's thread; offsets commit only after it returns. */
    @FunctionalInterface
    public interface RecordHandler {
        /**
         * @throws KafkaFormat.Malformed to skip the record, counted, with no retry
         * @throws Hold                  to keep the record uncommitted and pause until {@link Subscription#resume()}
         * @throws Exception             to retry the record, then count it failed
         */
        void onRecord(ConsumerRecord<String, byte[]> record) throws Exception;
    }

    /**
     * Thrown by a handler that cannot take a record yet: nothing is committed, the subscription pauses, and the record
     * is delivered again on {@link Subscription#resume()}.
     */
    public static final class Hold extends Exception {
        public Hold(String reason) {
            super(reason, null, false, false);
        }
    }

    /** The cluster's reachability as the receiver's own watch last saw it ({@link #reachability()}). */
    public record Reachability(String state, String lastError) {
    }

    /** A subscription's state. */
    public enum State {
        RUNNING, PAUSED, STOPPED;

        public String wire() {
            return name().toLowerCase(java.util.Locale.ROOT);
        }
    }

    /**
     * What a subscription has seen. {@code idle} counts the poll intervals in which the consumer polled and got no
     * record (caught up, or paused): proof that it is alive and, while paused, that it fetched nothing.
     */
    public record Counters(long received, long skippedOversize, long skippedMalformed, long retried, long failed,
                           long throttled, long idle) {
    }

    /** One topic's listener. */
    public interface Subscription extends AutoCloseable {
        String topic();

        State state();

        /** Pauses, and returns once the consumer has stopped fetching (at most ten seconds). */
        void pause();

        /** Resumes from the committed position. */
        void resume();

        Counters counters();

        /** Stops the listener; its handler is never called again. */
        @Override
        void close();
    }

    private final KafkaConfig config;
    private final BrokerGuard guard;
    private final Map<String, Listener> listeners = new ConcurrentHashMap<>();
    private volatile KafkaOperations<String, byte[]> deadLetters;
    private volatile boolean closed;
    private ClusterWatch watch;
    private final boolean ownsWatch;
    private boolean threadsTold;

    /**
     * @param config the topics and the group; a topic must allow {@code receive}
     * @param guard  the broker guard; the containers are built under it
     */
    public KafkaReceiver(KafkaConfig config, BrokerGuard guard) {
        this.config = Objects.requireNonNull(config, "config");
        this.guard = Objects.requireNonNull(guard, "an explicit broker guard is required");
        this.ownsWatch = true;
    }

    /** The card's receiver: its owner has told the guard the thread names and runs the probe. */
    KafkaReceiver(KafkaConfig config, BrokerGuard guard, ClusterWatch watch) {
        this.config = Objects.requireNonNull(config, "config");
        this.guard = Objects.requireNonNull(guard, "an explicit broker guard is required");
        this.watch = Objects.requireNonNull(watch, "watch");
        this.ownsWatch = false;
    }

    /** The producer a topic's dead-letter records go through; without one a failed record is only counted. */
    public KafkaReceiver deadLetters(KafkaOperations<String, byte[]> template) {
        this.deadLetters = template;
        return this;
    }

    /** The name prefix of a topic's listener threads. */
    public String threadPrefix(String topic) {
        return KafkaClients.CONTAINER_THREAD + config.asset() + "-" + topic;
    }

    /**
     * Starts receiving a topic, or answers the subscription already made for it. Before a listener dials, the guard
     * checks the bootstrap and, on the first subscription, a probe round on this thread describes the cluster and
     * checks the brokers it advertises; a receiver used on its own also tells the guard its client threads' names.
     * While the cluster does not answer (or a name does not resolve) the listener waits, {@code stopped}, and starts at
     * the first round that passes.
     *
     * @throws IllegalArgumentException when the topic does not allow receive
     * @throws IllegalStateException    when the guard refuses the bootstrap or an advertised broker, naming the rule
     */
    public synchronized Subscription subscribe(String topic, RecordHandler handler) {
        if (closed) {
            throw new IllegalStateException("the receiver is closed");
        }
        KafkaConfig.Topic t = config.topic(topic, KafkaConfig.Op.RECEIVE)
                .orElseThrow(() -> new IllegalArgumentException("topic " + topic + " does not allow receive"));
        Listener running = listeners.get(topic);
        if (running != null && !running.closed && (running.container.isRunning() || !running.started)) {
            return running;
        }
        try {
            guard.checkBootstrap(config.bootstrap());   // at each connect: the name is resolved and judged again
        } catch (BrokerGuard.Refused r) {
            if (!"unresolved".equals(r.rule())) {
                throw new IllegalStateException("the bootstrap was refused (" + r.rule() + "): " + r.getMessage(), r);
            }
        }
        if (ownsWatch && !threadsTold) {
            guard.guardThreads(Set.of(KafkaClients.CONTAINER_THREAD + config.asset() + "-",
                    KafkaClients.heartbeatThread(config.groupId()), KafkaClients.adminThread(config)));
            threadsTold = true;
        }
        ClusterWatch w = watch();
        if (!w.checked()) {
            w.probe();   // the advertised brokers are checked before the first listener dials them
        }
        if ("refused".equals(w.state().wire())) {
            throw new IllegalStateException(w.lastError());
        }
        Listener listener = new Listener(t, Objects.requireNonNull(handler, "handler"));
        listeners.put(topic, listener);
        if (w.checked()) {
            startListener(listener);
        }
        return listener;
    }

    private void startListener(Listener listener) {
        if (listener.started || listener.closed) {
            return;
        }
        listener.started = true;
        guard.building(() -> {
            listener.container.start();
            return null;
        });
    }

    /** Starts the listeners that waited for the first round that passed. */
    private synchronized void startWaiting() {
        if (!closed) {
            listeners.values().forEach(this::startListener);
        }
    }

    /** The receiver's own watch, built (and started) on first use. */
    private ClusterWatch watch() {
        if (watch == null) {
            ClusterWatch w = new ClusterWatch(config, guard, () -> new ArrayList<>(listeners.keySet()),
                    why -> listeners.values().forEach(Listener::close));
            w.whenChecked(this::startWaiting);
            watch = w;
            w.start();
        }
        return watch;
    }

    /** The subscription of a topic, if one was made. */
    public java.util.Optional<Subscription> subscription(String topic) {
        return java.util.Optional.ofNullable(listeners.get(topic));
    }

    public List<Subscription> subscriptions() {
        return new ArrayList<>(listeners.values());
    }

    /**
     * The cluster's reachability ({@code starting}, {@code running}, {@code unreachable} after three failed metadata
     * rounds, or {@code refused} when the guard refused an advertised broker, which stops every listener). The first
     * call starts the receiver's own watch under the same guard; a host that embeds the receiver reads it for its status.
     */
    public synchronized Reachability reachability() {
        if (watch == null && !closed) {
            watch();
        }
        ClusterWatch w = watch;
        return w == null ? new Reachability("stopped", "") : new Reachability(w.state().wire(), w.lastError());
    }

    @Override
    public synchronized void close() {
        closed = true;
        listeners.values().forEach(Listener::close);
        if (watch != null && ownsWatch) {
            watch.close();   // the card's watch is its owner's to close
        }
    }

    /** A token bucket of {@code maxPerSecond}, refilled continuously; {@link #take()} waits for a token. */
    static final class Budget {
        private final double perNano;
        private final double capacity;
        private double tokens;
        private long at;

        Budget(int perSecond) {
            this.perNano = perSecond / 1e9;
            this.capacity = perSecond;
            this.tokens = perSecond;
            this.at = System.nanoTime();
        }

        /** Takes one token; answers the nanoseconds it waited, 0 when one was there. */
        long take() {
            long waited = 0;
            while (true) {
                long wait;
                synchronized (this) {
                    long now = System.nanoTime();
                    tokens = Math.min(capacity, tokens + (now - at) * perNano);
                    at = now;
                    if (tokens >= 1) {
                        tokens -= 1;
                        return waited;
                    }
                    wait = (long) Math.ceil((1 - tokens) / perNano);
                }
                try {
                    TimeUnit.NANOSECONDS.sleep(wait);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return waited;
                }
                waited += wait;
            }
        }
    }

    private final class Listener implements Subscription, MessageListener<String, byte[]> {
        private final KafkaConfig.Topic topic;
        private final RecordHandler handler;
        private final ConcurrentMessageListenerContainer<String, byte[]> container;
        private final Budget budget;
        private final AtomicLong received = new AtomicLong();
        private final AtomicLong oversize = new AtomicLong();
        private final AtomicLong malformed = new AtomicLong();
        private final AtomicLong retried = new AtomicLong();
        private final AtomicLong failed = new AtomicLong();
        private final AtomicLong throttled = new AtomicLong();
        private final AtomicLong idle = new AtomicLong();
        private volatile CountDownLatch paused = new CountDownLatch(1);
        private volatile boolean closed;
        private volatile boolean started;

        Listener(KafkaConfig.Topic topic, RecordHandler handler) {
            this.topic = topic;
            this.handler = handler;
            this.budget = new Budget(topic.maxPerSecond());
            ContainerProperties props = new ContainerProperties(topic.name());
            props.setGroupId(config.groupId());
            props.setAckMode(ContainerProperties.AckMode.BATCH);
            props.setPollTimeout(1000);
            props.setMissingTopicsFatal(false);
            props.setShutdownTimeout(5000);
            props.setIdleEventInterval(POLL.toMillis());   // counted as idle: the consumer polled and got nothing
            props.setMessageListener(this);
            DefaultKafkaConsumerFactory<String, byte[]> consumers = new DefaultKafkaConsumerFactory<>(
                    KafkaClients.consumer(config, config.groupId(), topic.offsetReset(), "-" + topic.name()));
            container = new ConcurrentMessageListenerContainer<>(consumers, props);
            container.setConcurrency(1);
            container.setBeanName(threadPrefix(topic.name()));
            container.setAutoStartup(false);
            ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
            backOff.setInitialInterval(1000);
            backOff.setMultiplier(2.0);
            backOff.setMaxInterval(8000);
            DefaultErrorHandler errors = new DefaultErrorHandler(recoverer(), backOff);
            errors.addNotRetryableExceptions(KafkaFormat.Malformed.class);
            // a held record, or one that reached a closed listener, is never recovered: it is sought back on every turn
            // while the paused (or stopping) consumer fetches nothing, so it is never committed
            errors.setBackOffFunction((record, error) -> held(error)
                    ? new org.springframework.util.backoff.FixedBackOff(POLL.toMillis(), org.springframework.util.backoff.FixedBackOff.UNLIMITED_ATTEMPTS)
                    : null);
            container.setCommonErrorHandler(errors);
            container.setApplicationEventPublisher(this::onEvent);
        }

        private ConsumerRecordRecoverer recoverer() {
            return (record, error) -> {
                failed.incrementAndGet();
                KafkaOperations<String, byte[]> template = deadLetters;
                if (!topic.deadLetterTopic().isEmpty() && template != null) {
                    new DeadLetterPublishingRecoverer(template,
                            (r, e) -> new TopicPartition(topic.deadLetterTopic(), -1)).accept(record, error);
                }
            };
        }

        private void onEvent(Object event) {
            if (event instanceof ListenerContainerIdleEvent) {
                idle.incrementAndGet();
            } else if (event instanceof ConsumerPausedEvent) {
                paused.countDown();
            } else if (event instanceof ConsumerResumedEvent) {
                paused = new CountDownLatch(1);
            }
        }

        @Override
        public void onMessage(ConsumerRecord<String, byte[]> record) {
            if (closed) {
                // the container delivers the rest of its poll after a stop; returning would acknowledge (and, as the
                // container stops, commit) records no handler saw. Thrown, the error handler seeks them back instead.
                throw new Held(new Hold("the subscription to " + topic.name() + " is closed"));
            }
            if (record.value() != null && record.value().length > topic.maxValueBytes()) {
                oversize.incrementAndGet();
                return;
            }
            if (budget.take() > 0) {
                throttled.incrementAndGet();
            }
            try {
                handler.onRecord(record);
                received.incrementAndGet();
            } catch (KafkaFormat.Malformed m) {
                malformed.incrementAndGet();
            } catch (Hold h) {
                container.pause();   // takes effect before the next poll, so the sought-back record waits for resume()
                throw new Held(h);
            } catch (RuntimeException e) {
                retried.incrementAndGet();
                throw e;
            } catch (Exception e) {
                retried.incrementAndGet();
                throw new IllegalStateException(e);
            }
        }

        @Override
        public String topic() {
            return topic.name();
        }

        @Override
        public State state() {
            if (closed || !container.isRunning()) {
                return State.STOPPED;
            }
            return container.isPauseRequested() ? State.PAUSED : State.RUNNING;
        }

        @Override
        public void pause() {
            if (state() != State.RUNNING) {
                return;
            }
            CountDownLatch latch = paused;
            container.pause();
            try {
                if (!latch.await(10, TimeUnit.SECONDS) && !container.isContainerPaused()) {
                    System.getLogger(KafkaReceiver.class.getName()).log(System.Logger.Level.WARNING,
                            "topic {0}: the consumer did not report its pause within 10 s", topic.name());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void resume() {
            if (state() == State.PAUSED) {
                container.resume();
            }
        }

        @Override
        public Counters counters() {
            return new Counters(received.get(), oversize.get(), malformed.get(), retried.get(), failed.get(),
                    throttled.get(), idle.get());
        }

        @Override
        public void close() {
            closed = true;
            container.stop();
        }
    }

    /** A handler's {@link Hold}, carried through the container to the error handler. */
    private static final class Held extends RuntimeException {
        Held(Hold h) {
            super(h.getMessage(), h, false, false);
        }
    }

    private static boolean held(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof Held || t instanceof Hold) {
                return true;
            }
        }
        return false;
    }

    /** How long the consumer waits in one poll: a pause takes effect within it. */
    public static final Duration POLL = Duration.ofSeconds(1);
}
