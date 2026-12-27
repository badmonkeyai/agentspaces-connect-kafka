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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;

/**
 * A TCP relay on a free loopback port that refuses every connection until it is pointed at a broker: the bootstrap of a
 * connector that starts before its cluster (KRaft's embedded broker picks its own port, so a test cannot start one on
 * a port named in advance). Once pointed, it relays each connection; the clients then dial the brokers the metadata
 * advertises directly.
 */
final class Relay implements AutoCloseable {

    private final ServerSocket server;
    private volatile String target;

    Relay() throws IOException {
        server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        Thread.ofVirtual().name("relay-accept").start(this::accept);
    }

    int port() {
        return server.getLocalPort();
    }

    /** From now on, relays to {@code host:port}. */
    void to(String hostPort) {
        target = hostPort;
    }

    private void accept() {
        while (!server.isClosed()) {
            try {
                Socket in = server.accept();
                String t = target;
                if (t == null) {
                    in.close();   // as a closed port: the client's connection ends at once
                    continue;
                }
                int colon = t.lastIndexOf(':');
                Socket out = new Socket(t.substring(0, colon), Integer.parseInt(t.substring(colon + 1)));
                Thread.ofVirtual().start(() -> pipe(in, out));
                Thread.ofVirtual().start(() -> pipe(out, in));
            } catch (IOException e) {
                // closed, or one connection failed: the client retries
            }
        }
    }

    private static void pipe(Socket from, Socket to) {
        try (InputStream i = from.getInputStream(); OutputStream o = to.getOutputStream()) {
            i.transferTo(o);
        } catch (IOException ignored) {
            // the other side closed
        } finally {
            try {
                from.close();
                to.close();
            } catch (IOException ignored) {
                // closing
            }
        }
    }

    @Override
    public void close() throws IOException {
        server.close();
    }
}
