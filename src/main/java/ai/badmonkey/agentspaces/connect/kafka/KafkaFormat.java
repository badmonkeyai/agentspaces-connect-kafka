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

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Locale;

/**
 * How a topic's values are written and read (D4). The wire value is always bytes; the connector encodes and decodes
 * them itself, so no record header ever picks a class: {@code json} is parsed into a tree and written back compact,
 * {@code string} is strict UTF-8, and {@code bytes} travels as base64 text in rows and parameters.
 */
public enum KafkaFormat {
    JSON, STRING, BYTES;

    static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .disable(JsonParser.Feature.AUTO_CLOSE_SOURCE)
            .build();

    /** A value that does not fit its format. */
    public static final class Malformed extends Exception {
        public Malformed(String message) {
            super(message);
        }
    }

    public String wire() {
        return name().toLowerCase(Locale.ROOT);
    }

    public static KafkaFormat of(String wire) {
        for (KafkaFormat f : values()) {
            if (f.wire().equals(wire)) {
                return f;
            }
        }
        throw new IllegalArgumentException("a format is json, string or bytes, not " + wire);
    }

    /** The bytes to send for an operation's text value. */
    public byte[] encode(String text) throws Malformed {
        if (text == null) {
            throw new Malformed("no value");
        }
        return switch (this) {
            case JSON -> {
                try {
                    JsonNode tree = MAPPER.readTree(text);
                    if (tree == null || tree.isMissingNode()) {
                        throw new Malformed("the value is not JSON");
                    }
                    yield MAPPER.writeValueAsBytes(tree);
                } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
                    throw new Malformed("the value is not JSON: " + e.getOriginalMessage());
                }
            }
            case STRING -> text.getBytes(StandardCharsets.UTF_8);
            case BYTES -> {
                try {
                    yield Base64.getDecoder().decode(text);
                } catch (IllegalArgumentException e) {
                    throw new Malformed("the value is not base64");
                }
            }
        };
    }

    /** The text a row carries for a received value; {@code null} bytes (a tombstone) read as empty. */
    public String decode(byte[] value) throws Malformed {
        if (value == null) {
            return "";
        }
        return switch (this) {
            case JSON -> {
                try {
                    JsonNode tree = MAPPER.readTree(value);
                    if (tree == null || tree.isMissingNode()) {
                        throw new Malformed("the value is not JSON");
                    }
                    yield MAPPER.writeValueAsString(tree);
                } catch (java.io.IOException e) {
                    throw new Malformed("the value is not JSON");
                }
            }
            case STRING -> utf8(value);
            case BYTES -> Base64.getEncoder().encodeToString(value);
        };
    }

    /** Strict UTF-8: a byte sequence that is not UTF-8 is malformed, never replaced. */
    static String utf8(byte[] value) throws Malformed {
        try {
            return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(value)).toString();
        } catch (CharacterCodingException e) {
            throw new Malformed("the value is not UTF-8");
        }
    }
}
