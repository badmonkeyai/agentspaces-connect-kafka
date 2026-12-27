/*
 * Copyright 2026 Bad Monkey, Inc.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and limitations under the License.
 */

/**
 * The Kafka connector (srad/agentspaces-connect-kafka.md, AS-141): one AssetCard on Spring for Apache Kafka that
 * sends, requests with a reply, replies to a request that arrived over Kafka, and receives topics into a space.
 * {@link ai.badmonkey.agentspaces.connect.kafka.KafkaConnector} serves the card;
 * {@link ai.badmonkey.agentspaces.connect.kafka.KafkaReceiver} is the in-process consumer a host may embed.
 */
package ai.badmonkey.agentspaces.connect.kafka;
