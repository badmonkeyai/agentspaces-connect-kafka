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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A received record as a row (srad/agentspaces-connect-kafka.md §3.3): {@code topic}, {@code partition},
 * {@code offset}, {@code timestamp}, {@code key}, {@code format}, {@code value} (JSON or string as text, bytes as
 * base64) and {@code headers} (a JSON object; a value that is not printable UTF-8 is written {@code base64:<value>}).
 * A record that came as a request carries {@code replyTopic}, {@code correlation} (base64) and, when it names one,
 * {@code replyPartition}: what the {@code reply} operation takes to answer it.
 */
public final class KafkaRecordRow {

    /** The header Spring for Apache Kafka names a request's reply topic with. */
    public static final String REPLY_TOPIC = "kafka_replyTopic";
    /** The header Spring for Apache Kafka names a request's reply partition with. */
    public static final String REPLY_PARTITION = "kafka_replyPartition";
    /** The header Spring for Apache Kafka correlates a request and its reply with. */
    public static final String CORRELATION_ID = "kafka_correlationId";
    /** The header every record the connector writes carries, so a consumer can drop a duplicate. */
    public static final String INVOCATION_ID = "aspace-invocation-id";

    private KafkaRecordRow() {
    }

    /**
     * The row of one received record.
     *
     * @throws KafkaFormat.Malformed when the value does not fit the topic's format
     */
    public static Map<String, String> of(ConsumerRecord<String, byte[]> record, KafkaFormat format)
            throws KafkaFormat.Malformed {
        Map<String, String> row = new LinkedHashMap<>();
        row.put("topic", record.topic());
        row.put("partition", Integer.toString(record.partition()));
        row.put("offset", Long.toString(record.offset()));
        row.put("timestamp", record.timestamp() < 0 ? "" : Instant.ofEpochMilli(record.timestamp()).toString());
        row.put("key", record.key() == null ? "" : record.key());
        row.put("format", format.wire());
        row.put("value", format.decode(record.value()));
        row.put("headers", headers(record.headers()));
        Header replyTopic = record.headers().lastHeader(REPLY_TOPIC);
        Header correlation = record.headers().lastHeader(CORRELATION_ID);
        if (replyTopic != null && correlation != null) {
            row.put("replyTopic", new String(replyTopic.value(), StandardCharsets.UTF_8));
            row.put("correlation", Base64.getEncoder().encodeToString(correlation.value()));
            Header partition = record.headers().lastHeader(REPLY_PARTITION);
            if (partition != null && partition.value() != null && partition.value().length == 4) {
                row.put("replyPartition", Integer.toString(java.nio.ByteBuffer.wrap(partition.value()).getInt()));
            }
        }
        return row;
    }

    /** The headers as a JSON object; for a repeated key the last value wins, as {@code lastHeader} reads it. */
    public static String headers(Headers headers) {
        ObjectNode json = KafkaFormat.MAPPER.createObjectNode();
        for (Header h : headers) {
            json.put(h.key(), text(h.value()));
        }
        try {
            return KafkaFormat.MAPPER.writeValueAsString(json);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * The headers an operation names: a JSON object of strings.
     *
     * @throws IllegalArgumentException when the text is not such an object
     */
    public static Headers parseHeaders(String json) {
        RecordHeaders headers = new RecordHeaders();
        if (json == null || json.isBlank()) {
            return headers;
        }
        JsonNode tree;
        try {
            tree = KafkaFormat.MAPPER.readTree(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("headers is not a JSON object of strings");
        }
        if (tree == null || !tree.isObject()) {
            throw new IllegalArgumentException("headers is not a JSON object of strings");
        }
        for (Iterator<Map.Entry<String, JsonNode>> it = tree.fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> e = it.next();
            if (!e.getValue().isTextual()) {
                throw new IllegalArgumentException("header " + e.getKey() + " is not a string");
            }
            if (e.getKey().startsWith("kafka_") || e.getKey().equals(INVOCATION_ID)) {
                throw new IllegalArgumentException("header " + e.getKey() + " is the connector's to set");
            }
            headers.add(e.getKey(), e.getValue().asText().getBytes(StandardCharsets.UTF_8));
        }
        return headers;
    }

    private static String text(byte[] value) {
        if (value == null) {
            return "";
        }
        try {
            String s = KafkaFormat.utf8(value);
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                if (c < 0x20 && c != '\t' && c != '\n' && c != '\r' || c == 0x7f) {
                    return "base64:" + Base64.getEncoder().encodeToString(value);
                }
            }
            return s;
        } catch (KafkaFormat.Malformed e) {
            return "base64:" + Base64.getEncoder().encodeToString(value);
        }
    }
}
