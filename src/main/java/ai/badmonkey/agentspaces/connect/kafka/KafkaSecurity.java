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

import java.net.URI;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * How the clients reach the brokers (srad/agentspaces-connect-kafka.md §3.6): {@code SASL_SSL} with SCRAM-SHA-256,
 * SCRAM-SHA-512 or OAUTHBEARER, {@code SSL} with a client certificate (mTLS), or {@code PLAINTEXT} for a broker on
 * this machine during development. The user name, the secret, the trusted certificates and the client key come from
 * suppliers that {@link KafkaClients} reads when it builds a client; this record stores none of them.
 *
 * @param protocol      the security protocol
 * @param mechanism     the SASL mechanism, {@code null} for SSL and PLAINTEXT
 * @param tokenEndpoint the OAuth token endpoint (https) for OAUTHBEARER, blank otherwise
 * @param user          the SCRAM user or the OAuth client id
 * @param secret        the SCRAM password or the OAuth client secret
 * @param trustPem      the brokers' CA certificates in PEM, or {@code null} for the JDK's trust store
 * @param keyPem        for SSL: the client's private key and certificate chain in PEM
 */
public record KafkaSecurity(Protocol protocol, Mechanism mechanism, String tokenEndpoint, Supplier<char[]> user,
                            Supplier<char[]> secret, Supplier<char[]> trustPem, Supplier<char[]> keyPem) {

    /** The protocols the connector speaks. */
    public enum Protocol {
        SASL_SSL, SSL, PLAINTEXT
    }

    /** The SASL mechanisms the connector uses. PLAIN and GSSAPI are never among them. */
    public enum Mechanism {
        SCRAM_SHA_256("SCRAM-SHA-256"), SCRAM_SHA_512("SCRAM-SHA-512"), OAUTHBEARER("OAUTHBEARER");

        private final String wire;

        Mechanism(String wire) {
            this.wire = wire;
        }

        public String wire() {
            return wire;
        }

        public static Mechanism of(String wire) {
            for (Mechanism m : values()) {
                if (m.wire.equals(wire)) {
                    return m;
                }
            }
            throw new IllegalArgumentException("the mechanism is SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER, not " + wire);
        }
    }

    public KafkaSecurity {
        Objects.requireNonNull(protocol, "protocol");
        tokenEndpoint = tokenEndpoint == null ? "" : tokenEndpoint;
        switch (protocol) {
            case SASL_SSL -> {
                Objects.requireNonNull(mechanism, "SASL_SSL needs a mechanism");
                Objects.requireNonNull(user, "SASL_SSL needs the user supplier");
                Objects.requireNonNull(secret, "SASL_SSL needs the secret supplier");
                if (mechanism == Mechanism.OAUTHBEARER) {
                    URI uri = URI.create(tokenEndpoint);
                    if (!"https".equals(uri.getScheme()) || uri.getHost() == null || uri.getRawUserInfo() != null) {
                        throw new IllegalArgumentException("OAUTHBEARER needs an https token endpoint");
                    }
                } else if (!tokenEndpoint.isEmpty()) {
                    throw new IllegalArgumentException("a token endpoint goes with OAUTHBEARER only");
                }
            }
            case SSL -> {
                Objects.requireNonNull(keyPem, "SSL (mTLS) needs the client key supplier");
                if (mechanism != null) {
                    throw new IllegalArgumentException("SSL takes no SASL mechanism");
                }
            }
            case PLAINTEXT -> {
                if (mechanism != null || user != null || secret != null || trustPem != null || keyPem != null) {
                    throw new IllegalArgumentException("PLAINTEXT takes no mechanism and no secret");
                }
            }
        }
    }

    /** SCRAM over TLS. */
    public static KafkaSecurity scram(Mechanism mechanism, Supplier<char[]> user, Supplier<char[]> password,
                                      Supplier<char[]> trustPem) {
        if (mechanism == Mechanism.OAUTHBEARER) {
            throw new IllegalArgumentException("use oauth() for OAUTHBEARER");
        }
        return new KafkaSecurity(Protocol.SASL_SSL, mechanism, "", user, password, trustPem, null);
    }

    /** OAUTHBEARER (client credentials) over TLS. */
    public static KafkaSecurity oauth(String tokenEndpoint, Supplier<char[]> clientId, Supplier<char[]> clientSecret,
                                      Supplier<char[]> trustPem) {
        return new KafkaSecurity(Protocol.SASL_SSL, Mechanism.OAUTHBEARER, tokenEndpoint, clientId, clientSecret,
                trustPem, null);
    }

    /** TLS with a client certificate. */
    public static KafkaSecurity mtls(Supplier<char[]> keyAndChainPem, Supplier<char[]> trustPem) {
        return new KafkaSecurity(Protocol.SSL, null, "", null, null, trustPem, keyAndChainPem);
    }

    /** No TLS and no SASL: only with {@link KafkaConfig.Builder#plainForDevelopment()}. */
    public static KafkaSecurity plaintext() {
        return new KafkaSecurity(Protocol.PLAINTEXT, null, "", null, null, null, null);
    }

    @Override
    public String toString() {
        return "KafkaSecurity[" + protocol + (mechanism == null ? "" : " " + mechanism.wire()) + "]";
    }
}
