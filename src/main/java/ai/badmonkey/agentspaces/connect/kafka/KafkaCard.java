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
import ai.badmonkey.agentspaces.common.id.GroupId;
import ai.badmonkey.agentspaces.common.id.PeerId;
import ai.badmonkey.agentspaces.connect.AssetInvocations;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The Kafka AssetCard ({@code kafka://<cluster>/<asset>}), built by hand as the IEM card is (P2), with the existing
 * {@code access} keys only (P1). It names the topics each operation may use, and never a broker, a port or a secret.
 */
public final class KafkaCard {

    static final Duration TTL = Duration.ofMinutes(2);

    private KafkaCard() {
    }

    public static AssetCard of(KafkaConfig config, GroupId group, PeerId issuer, Instant now) {
        Map<String, String> access = new LinkedHashMap<>();
        access.put("mode", "read-invoke");
        access.put("query", "aspace:cap/data-query");
        access.put("invoke", AssetInvocations.CAPABILITY);
        access.put("parameters", "view,topic,limit");
        access.put("views", "recent,status");
        access.put("invoke-ops", String.join(",", KafkaAssetProvider.OPERATIONS));
        param(access, "send", "topic,key,value,headers,format", "write",
                "Sends one record to " + list(config, KafkaConfig.Op.SEND) + ". value is JSON, text or base64 by the "
                        + "topic's format; headers is a JSON object of strings. Answers the partition and offset.");
        param(access, "request", "topic,key,value,headers,format,timeout", "write",
                "Sends one request to " + list(config, KafkaConfig.Op.REQUEST) + " and waits for its reply (timeout"
                        + " at most " + config.maxReplyWait() + "). Answers the reply's value, key and headers.");
        param(access, "reply", "topic,correlation,partition,key,value,headers,format", "write",
                "Answers a request that arrived over Kafka: topic and correlation (and partition, when given) come"
                        + " from the request's row (replyTopic, correlation, replyPartition). Reply topics: "
                        + list(config, KafkaConfig.Op.REPLY) + ".");
        param(access, "receive", "topic", "write",
                "Starts receiving " + list(config, KafkaConfig.Op.RECEIVE) + " into the space: one AssetChange per"
                        + " record, leased " + config.freshness() + ", best effort.");
        param(access, "pause", "topic", "write", "Pauses receiving a topic, or every receive topic.");
        param(access, "resume", "topic", "write", "Resumes receiving from the committed offset.");
        param(access, "status", "", "read", "The cluster's reachability and each topic's state, lag and counters.");
        Map<String, String> costs = Map.of(
                "max-reply-wait", config.maxReplyWait().toString(),
                "max-per-second", Integer.toString(config.topics().values().stream()
                        .mapToInt(KafkaConfig.Topic::maxPerSecond).max().orElse(0)),
                "recent-limit", Integer.toString(config.recentLimit()));
        return new AssetCard("aspace://" + group.value() + "/asset/" + issuer.value() + "/" + config.asset(),
                issuer, group, now, TTL, config.asset(), "kafka://" + config.cluster() + "/" + config.asset(),
                description(config), "kafka:topics", config.freshness().toString(), costs, access);
    }

    private static void param(Map<String, String> access, String op, String params, String effect, String text) {
        access.put("parameters." + op, params);
        access.put("effects." + op, effect);
        access.put("description." + op, text);
    }

    private static String list(KafkaConfig config, KafkaConfig.Op op) {
        List<String> topics = config.topicsFor(op);
        return topics.isEmpty() ? "no topic" : String.join(", ", topics);
    }

    private static String description(KafkaConfig config) {
        return "Apache Kafka cluster " + config.cluster() + ": send to " + list(config, KafkaConfig.Op.SEND)
                + "; request with a reply on " + list(config, KafkaConfig.Op.REQUEST) + "; receive "
                + list(config, KafkaConfig.Op.RECEIVE) + " into the space as AssetChange entries (best effort, leased "
                + config.freshness() + "). The recent view holds the last received rows per topic.";
    }
}
