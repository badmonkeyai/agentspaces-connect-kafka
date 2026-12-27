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

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Which brokers the clients may reach (srad/agentspaces-connect-kafka.md §3.6). {@link KafkaAssetProvider} and a
 * {@link KafkaReceiver} used on its own check the bootstrap before any client exists, and the brokers the cluster
 * advertises at a first probe round before any client dials them, then both again, resolved anew, at every probe
 * round; a refusal stops the clients and the card reports {@code refused}. A name that does not resolve
 * ({@code unresolved}) is not a refusal: the round fails, and the next one asks again. Both name the threads their
 * clients dial from ({@link #guardThreads}), so a guard that watches name lookups per thread can cover them. A
 * connector requires a guard: {@link #loopbackOnly()} for tests and development, {@link #privateNetworks} for a
 * cluster anywhere else (public addresses, and the private ones an administrator lists), {@link #any()} only by an
 * explicit choice, and a host's own checks built around {@link PrivateNetworks}.
 */
public interface BrokerGuard {

    /** A broker the guard refuses, with the rule that refused it. */
    final class Refused extends Exception {
        private final String rule;

        public Refused(String rule, String message) {
            super(message);
            this.rule = rule;
        }

        public String rule() {
            return rule;
        }
    }

    /**
     * Checks the bootstrap before a client exists.
     *
     * @param hostPorts the bootstrap brokers, {@code host:port}
     * @throws Refused when one may not be reached
     */
    void checkBootstrap(List<String> hostPorts) throws Refused;

    /**
     * Checks the brokers the cluster metadata advertises.
     *
     * @param hostPorts the advertised brokers, {@code host:port}
     * @throws Refused when one may not be reached
     */
    void checkAdvertised(List<String> hostPorts) throws Refused;

    /**
     * Told once, before the clients start, the name prefixes of the threads the clients dial from: the producer's
     * network thread, the listener containers' threads, the consumer heartbeat threads and the admin client's thread.
     */
    default void guardThreads(Set<String> threadPrefixes) {
    }

    /** Builds a client; a client resolves the bootstrap on the building thread, so a guard may scope that thread. */
    default <T> T building(Supplier<T> build) {
        return build.get();
    }

    /** Admits only brokers whose names resolve to loopback addresses: tests and a broker on this machine. */
    static BrokerGuard loopbackOnly() {
        return new BrokerGuard() {
            @Override
            public void checkBootstrap(List<String> hostPorts) throws Refused {
                check(hostPorts);
            }

            @Override
            public void checkAdvertised(List<String> hostPorts) throws Refused {
                check(hostPorts);
            }

            private void check(List<String> hostPorts) throws Refused {
                for (String hp : hostPorts) {
                    String host = host(hp);
                    try {
                        InetAddress[] all = InetAddress.getAllByName(host);
                        for (InetAddress a : all) {
                            if (!a.isLoopbackAddress()) {
                                throw new Refused("loopback-only", hp + " resolves to " + a.getHostAddress()
                                        + ", not to a loopback address");
                            }
                        }
                    } catch (UnknownHostException e) {
                        throw new Refused("unresolved", hp + " does not resolve");
                    }
                }
            }

            @Override
            public String toString() {
                return "BrokerGuard.loopbackOnly";
            }
        };
    }

    /** Admits every broker. Choose it only where the network itself decides what the clients reach. */
    static BrokerGuard any() {
        return new BrokerGuard() {
            @Override
            public void checkBootstrap(List<String> hostPorts) {
            }

            @Override
            public void checkAdvertised(List<String> hostPorts) {
            }

            @Override
            public String toString() {
                return "BrokerGuard.any";
            }
        };
    }

    /**
     * The one broker-address rule of the Kafka feature, with an empty allowlist: public addresses only.
     *
     * @param allowPrivate the administrator's private broker hosts and ranges ({@link PrivateNetworks#parse}); empty
     *                     by default, which refuses every private address
     * @param deployment   the deployment the audit lines name
     */
    static PrivateNetworks privateNetworks(List<String> allowPrivate, String deployment) {
        return new PrivateNetworks(allowPrivate, deployment, InetAddress::getAllByName, Audit.LOG);
    }

    /** How a broker's addresses are found; the JDK's resolver by default. */
    @FunctionalInterface
    interface Resolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    /**
     * One audited decision: {@code refused}, or {@code allowed-private} the first time a host is admitted on a given
     * private address.
     *
     * @param deployment the deployment whose clients asked
     * @param outcome    {@code refused} or {@code allowed-private}
     * @param what       {@code bootstrap}, {@code broker} (advertised) or {@code lookup} (a client thread's own)
     * @param broker     the host, or {@code host:port}
     * @param address    the address decided on, or empty when the name did not resolve
     * @param rule       the entry that admitted it, or the rule that refused it
     */
    record AuditEvent(String deployment, String outcome, String what, String broker, String address, String rule) {
    }

    /** Where {@link PrivateNetworks} records its decisions. */
    @FunctionalInterface
    interface Audit {
        /** Logs a refusal at WARNING and an admitted private address at INFO, each with the deployment. */
        Audit LOG = e -> System.getLogger(BrokerGuard.class.getName()).log(
                "refused".equals(e.outcome()) ? System.Logger.Level.WARNING : System.Logger.Level.INFO,
                "kafka broker guard, deployment {0}: {1} {2} {3}{4} ({5})", e.deployment(), e.outcome(), e.what(),
                e.broker(), e.address().isEmpty() ? "" : " at " + e.address(), e.rule());

        void record(AuditEvent event);
    }

    /**
     * The broker-address rule (owner decision 2026-12-26, srad/agentspaces-connect-kafka.md §10.3). Every check resolves
     * the name again and judges each address it gets, so a name that changes its answer (DNS rebinding) is judged on
     * the new one:
     * <ul>
     *   <li>a public address is admitted;</li>
     *   <li>a private network address ({@code 10/8}, {@code 172.16/12}, {@code 192.168/16}, {@code 100.64/10},
     *       {@code fc00::/7}, also when carried inside IPv6) is admitted only when the administrator's
     *       {@code allowPrivate} lists the host's name or a range that holds the address;</li>
     *   <li>loopback, link-local, cloud metadata, unspecified, multicast and reserved addresses are refused whatever the
     *       list says; loopback brokers are for {@link BrokerGuard#loopbackOnly()} (development and the FIT);</li>
     *   <li>a name that does not resolve is refused.</li>
     * </ul>
     * Each refusal, and each private address admitted (once per host and address), goes to the {@link Audit} with the
     * deployment. A host adds its own checks around this one (a host's own allowlist, a per-lookup thread guard) through
     * {@link #check} and {@link #admits}.
     */
    final class PrivateNetworks implements BrokerGuard {

        /** The most entries {@code allowPrivate} holds. */
        public static final int MAX_ENTRIES = 64;
        private static final Pattern HOST = Pattern.compile(
                "[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)*");
        private static final Pattern IPV4 = Pattern.compile("\\d{1,3}(\\.\\d{1,3}){3}");
        /** The ranges a list may open, as {address, prefix}: the private networks a cluster lives on. */
        private static final List<Range> LISTABLE = List.of(Range.of("10.0.0.0", 8), Range.of("172.16.0.0", 12),
                Range.of("192.168.0.0", 16), Range.of("100.64.0.0", 10), Range.of("fc00::", 7));
        /** Metadata addresses inside listable ranges: never admitted. */
        private static final Set<String> METADATA = Set.of("169.254.169.254", "169.254.169.253", "169.254.169.123",
                "169.254.170.2", "169.254.170.23", "100.100.100.200", "192.0.0.192", "fd00:ec2:0:0:0:0:0:254",
                "fd00:ec2:0:0:0:0:0:23");

        private final List<String> entries;
        private final Set<String> hosts;
        private final List<Range> ranges;
        private final String deployment;
        private final Resolver resolver;
        private final Audit audit;
        private final Set<String> admittedOnce = ConcurrentHashMap.newKeySet();

        public PrivateNetworks(List<String> allowPrivate, String deployment, Resolver resolver, Audit audit) {
            this.entries = parse(allowPrivate);
            this.deployment = deployment == null || deployment.isBlank() ? "-" : deployment.strip();
            this.resolver = Objects.requireNonNull(resolver, "resolver");
            this.audit = Objects.requireNonNull(audit, "audit");
            Set<String> h = new java.util.LinkedHashSet<>();
            List<Range> r = new ArrayList<>();
            for (String e : entries) {
                Range range = Range.parse(e);
                if (range == null) {
                    h.add(e);
                } else {
                    r.add(range);
                }
            }
            this.hosts = Set.copyOf(h);
            this.ranges = List.copyOf(r);
        }

        /**
         * Checks an {@code allowPrivate} list: each entry a host name, or an IP address or CIDR range inside a private
         * network range, without a port. Answers the entries in lower case.
         *
         * @throws IllegalArgumentException naming the entry that cannot be used
         */
        public static List<String> parse(List<String> allowPrivate) {
            if (allowPrivate == null || allowPrivate.isEmpty()) {
                return List.of();
            }
            if (allowPrivate.size() > MAX_ENTRIES) {
                throw new IllegalArgumentException("allowPrivate holds at most " + MAX_ENTRIES + " entries");
            }
            List<String> out = new ArrayList<>();
            for (String raw : allowPrivate) {
                String e = raw == null ? "" : raw.strip().toLowerCase(Locale.ROOT);
                if (e.endsWith(".") && !e.contains("/")) {
                    e = e.substring(0, e.length() - 1);
                }
                if (e.isEmpty()) {
                    throw new IllegalArgumentException("allowPrivate holds an empty entry");
                }
                if (literal(e) || e.contains("/")) {
                    Range range = Range.parse(e);
                    if (range == null) {
                        throw new IllegalArgumentException("allowPrivate entry '" + raw + "' is not a host name, an IP address or "
                                + "a CIDR range, without a port");
                    }
                    if (LISTABLE.stream().noneMatch(l -> l.holds(range))) {
                        throw new IllegalArgumentException("allowPrivate entry '" + raw + "' is not inside a private network "
                                + "range (10/8, 172.16/12, 192.168/16, 100.64/10, fc00::/7); loopback, link-local and "
                                + "public ranges cannot be listed");
                    }
                } else if (!HOST.matcher(e).matches() || e.length() > 253 || e.equals("localhost")
                        || e.endsWith(".localhost")) {
                    throw new IllegalArgumentException("allowPrivate entry '" + raw + "' is a host name, an IP address or a "
                            + "CIDR range, without a port");
                }
                if (!out.contains(e)) {
                    out.add(e);
                }
            }
            return List.copyOf(out);
        }

        /** The list this guard applies, checked. */
        public List<String> allowPrivate() {
            return entries;
        }

        public String deployment() {
            return deployment;
        }

        @Override
        public void checkBootstrap(List<String> hostPorts) throws Refused {
            for (String hp : hostPorts) {
                check(hp, "bootstrap");
            }
        }

        @Override
        public void checkAdvertised(List<String> hostPorts) throws Refused {
            for (String hp : hostPorts) {
                check(hp, "broker");
            }
        }

        /**
         * Resolves a broker now and judges every address it gets.
         *
         * @param what {@code bootstrap} or {@code broker}, for the message and the audit
         * @return the addresses, each admitted
         * @throws Refused {@code address}, {@code unresolved} or {@code private-address}
         */
        public List<InetAddress> check(String hostPort, String what) throws Refused {
            String host;
            try {
                host = BrokerGuard.host(hostPort);
                BrokerGuard.port(hostPort);
            } catch (RuntimeException e) {
                refuse(what, hostPort, "", "address");
                throw new Refused("address", what + " " + hostPort + " is not host:port");
            }
            InetAddress[] all;
            try {
                all = resolver.resolve(host);
            } catch (UnknownHostException | RuntimeException e) {
                all = null;
            }
            if (all == null || all.length == 0) {
                refuse(what, hostPort, "", "unresolved");
                throw new Refused("unresolved", what + " " + hostPort + " does not resolve");
            }
            List<InetAddress> addresses = Arrays.asList(all);
            String why = judge(what, host, hostPort, addresses);
            if (why != null) {
                throw new Refused("private-address", what + " " + hostPort + " refused: " + why);
            }
            return List.copyOf(addresses);
        }

        /**
         * Whether a lookup a client thread made itself passes the rule: a host's per-lookup guard calls it, so a
         * reconnect that resolves a name again is judged on its new answer before a socket opens.
         */
        public boolean admits(String host, List<InetAddress> addresses) {
            if (host == null || addresses == null || addresses.isEmpty()) {
                refuse("lookup", String.valueOf(host), "", "unresolved");
                return false;
            }
            return judge("lookup", host, host, addresses) == null;
        }

        /** Null when every address is admitted, else the reason in words (audited). */
        private String judge(String what, String host, String broker, List<InetAddress> addresses) {
            String name = name(host);
            for (InetAddress a : addresses) {
                if (a == null) {
                    refuse(what, broker, "", "unresolved");
                    return "it resolves to no address";
                }
                String cls = classOf(a);
                if (cls == null) {
                    continue;
                }
                String address = a.getHostAddress();
                if (!listable(a)) {
                    refuse(what, broker, address, "private-address");
                    return "it resolves to " + address + ", " + cls + ", which allowPrivate cannot admit";
                }
                String by = admittedBy(name, a);
                if (by == null) {
                    refuse(what, broker, address, "private-address");
                    return "it resolves to " + address + ", " + cls + " that is not on allowPrivate";
                }
                if (admittedOnce.size() > 4096) {
                    admittedOnce.clear();
                }
                if (admittedOnce.add(name + "|" + address)) {
                    audit.record(new AuditEvent(deployment, "allowed-private", what, broker, address, "allowPrivate " + by));
                }
            }
            return null;
        }

        private String admittedBy(String name, InetAddress a) {
            if (hosts.contains(name)) {
                return name;
            }
            byte[] raw = normal(a);
            for (Range r : ranges) {
                if (r.holds(raw)) {
                    return r.text();
                }
            }
            return null;
        }

        private void refuse(String what, String broker, String address, String rule) {
            audit.record(new AuditEvent(deployment, "refused", what, broker, address, rule));
        }

        @Override
        public String toString() {
            return "BrokerGuard.privateNetworks" + entries;
        }

        private static String name(String host) {
            String h = host.strip().toLowerCase(Locale.ROOT);
            return h.endsWith(".") ? h.substring(0, h.length() - 1) : h;
        }

        private static boolean literal(String s) {
            return IPV4.matcher(s).matches() || s.contains(":");
        }

        /** Whether a list may open this private address: a private network, not a metadata address. */
        static boolean listable(InetAddress a) {
            if (METADATA.contains(a.getHostAddress())) {
                return false;
            }
            byte[] raw = normal(a);
            return raw != null && LISTABLE.stream().anyMatch(l -> l.holds(raw));
        }

        /** The address to judge: an IPv4 address carried inside IPv6 is judged as itself. */
        static byte[] normal(InetAddress a) {
            byte[] raw = a.getAddress();
            if (raw.length == 16) {
                byte[] v4 = embeddedIpv4(raw);
                return v4 != null ? v4 : raw;
            }
            return raw;
        }

        /**
         * The class of a private address in words, or null for a public one. The rule is the common private-address
         * refusal (loopback, site-local, link-local, any-local, multicast, {@code fc00::/7}, {@code 100.64/10},
         * {@code 0/8}, {@code 224/3}, {@code 192.0.0.0/24}, {@code 192.88.99.0/24}, {@code 198.18/15}, Teredo and
         * benchmarking IPv6, and the IPv4 address a mapped, compatible, NAT64 or 6to4 address carries).
         */
        static String classOf(InetAddress a) {
            if (METADATA.contains(a.getHostAddress())) {
                return "a cloud metadata address";
            }
            if (a.isLoopbackAddress()) {
                return "a loopback address";
            }
            if (a.isAnyLocalAddress()) {
                return "the unspecified address";
            }
            if (a.isLinkLocalAddress()) {
                return "a link-local address";
            }
            if (a.isMulticastAddress()) {
                return "a multicast address";
            }
            byte[] raw = a.getAddress();
            if (raw.length == 16) {
                if ((raw[0] & 0xFE) == 0xFC) {
                    return "an IPv6 unique-local address";
                }
                if (a.isSiteLocalAddress()) {
                    return "an IPv6 site-local address";
                }
                if (raw[0] == 0x20 && raw[1] == 0x01 && raw[2] == 0 && (raw[3] == 0
                        || (raw[3] == 0x02 && raw[4] == 0 && raw[5] == 0))) {
                    return "a reserved IPv6 address (Teredo or benchmarking)";
                }
                byte[] v4 = embeddedIpv4(raw);
                if (v4 == null) {
                    return null;
                }
                String inner = classOfIpv4(v4);
                return inner == null ? null : inner + " inside IPv6";
            }
            return classOfIpv4(raw);
        }

        private static String classOfIpv4(byte[] raw) {
            int first = raw[0] & 0xFF;
            int second = raw[1] & 0xFF;
            int third = raw[2] & 0xFF;
            int fourth = raw[3] & 0xFF;
            if (first == 169 && second == 254 && third == 169 && fourth == 254 || first == 100 && second == 100
                    && third == 100 && fourth == 200) {
                return "a cloud metadata address";
            }
            if (first == 127) {
                return "a loopback address";
            }
            if (first == 169 && second == 254) {
                return "a link-local address";
            }
            if (first == 10 || first == 172 && (second & 0xF0) == 16 || first == 192 && second == 168) {
                return "a private network address";
            }
            if (first == 100 && (second & 0xC0) == 0x40) {
                return "a shared address (carrier-grade NAT)";
            }
            if (first == 0 || first >= 224 || first == 192 && second == 0 && third == 0
                    || first == 192 && second == 88 && third == 99 || first == 198 && (second & 0xFE) == 18) {
                return "a reserved address";
            }
            return null;
        }

        /** The IPv4 address a mapped, compatible, NAT64 ({@code 64:ff9b::/96}) or 6to4 address carries, else null. */
        private static byte[] embeddedIpv4(byte[] raw) {
            int w0 = ((raw[0] & 0xFF) << 8) | (raw[1] & 0xFF);
            int w1 = ((raw[2] & 0xFF) << 8) | (raw[3] & 0xFF);
            int w2 = ((raw[4] & 0xFF) << 8) | (raw[5] & 0xFF);
            if (w0 == 0x0064 && w1 == 0xff9b && w2 == 0x0001) {
                return new byte[4];   // the local-use NAT64 prefix: judged as 0.0.0.0, never admitted
            }
            boolean zeroTo9 = true;
            for (int i = 4; i < 10; i++) {
                zeroTo9 &= raw[i] == 0;
            }
            boolean zeroTo11 = zeroTo9 && raw[10] == 0 && raw[11] == 0;
            boolean mapped = zeroTo9 && (raw[10] & 0xFF) == 0xFF && (raw[11] & 0xFF) == 0xFF;
            if (w0 == 0 && w1 == 0 && (mapped || zeroTo11) || w0 == 0x0064 && w1 == 0xff9b && zeroTo11) {
                return Arrays.copyOfRange(raw, 12, 16);
            }
            if (w0 == 0x2002) {
                return Arrays.copyOfRange(raw, 2, 6);
            }
            return null;
        }

        /** An address range: the network's bytes and its prefix length. */
        private record Range(String text, byte[] network, int prefix) {

            static Range of(String address, int prefix) {
                return parse(address + "/" + prefix);
            }

            /** A literal address or CIDR range, or null when the text is not one; never a name lookup. */
            static Range parse(String text) {
                int slash = text.indexOf('/');
                String addr = slash < 0 ? text : text.substring(0, slash);
                if (!literal(addr) || IPV4.matcher(addr).matches()
                        && Arrays.stream(addr.split("\\.")).anyMatch(o -> Integer.parseInt(o) > 255)) {
                    return null;
                }
                byte[] raw;
                try {
                    raw = InetAddress.getByName(addr).getAddress();   // a literal: no lookup
                } catch (UnknownHostException e) {
                    return null;
                }
                int prefix;
                try {
                    prefix = slash < 0 ? raw.length * 8 : Integer.parseInt(text.substring(slash + 1));
                } catch (NumberFormatException e) {
                    return null;
                }
                if (prefix < 0 || prefix > raw.length * 8) {
                    return null;
                }
                return new Range(text, mask(raw, prefix), prefix);
            }

            boolean holds(byte[] address) {
                return address != null && address.length == network.length
                        && Arrays.equals(mask(address, prefix), network);
            }

            boolean holds(Range inner) {
                return inner.network.length == network.length && inner.prefix >= prefix && holds(inner.network);
            }

            private static byte[] mask(byte[] raw, int prefix) {
                byte[] out = raw.clone();
                for (int i = 0; i < out.length; i++) {
                    int bits = Math.max(0, Math.min(8, prefix - i * 8));
                    out[i] = (byte) (out[i] & (0xFF << (8 - bits)));
                }
                return out;
            }
        }
    }

    /** The host of {@code host:port}, without the brackets of an IPv6 literal. */
    static String host(String hostPort) {
        int colon = hostPort.lastIndexOf(':');
        String host = colon < 0 ? hostPort : hostPort.substring(0, colon);
        return host.startsWith("[") && host.endsWith("]") ? host.substring(1, host.length() - 1) : host;
    }

    /** The port of {@code host:port}. */
    static int port(String hostPort) {
        return Integer.parseInt(hostPort.substring(hostPort.lastIndexOf(':') + 1));
    }
}
