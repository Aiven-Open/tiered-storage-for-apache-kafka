/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.aiven.kafka.tieredstorage.iceberg;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.server.log.remote.storage.LogSegmentData;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentId;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentMetadata;
import org.apache.kafka.server.log.remote.storage.RemoteStorageManager;

import io.aiven.kafka.tieredstorage.iceberg.kafka.KafkaBatchWriter;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;

class DualFormatRemoteStorageManagerTest {
    @TempDir
    Path tempDir;

    // The Iceberg RSM can also be configured on its own.
    static Stream<Supplier<RemoteStorageManager>> rsms() {
        return Stream.of(DualFormatRemoteStorageManager::new, IcebergRemoteStorageManager::new);
    }

    @ParameterizedTest
    @MethodSource("rsms")
    void writesAndReadsIcebergSegments(final Supplier<RemoteStorageManager> rsms,
                                       @TempDir final Path localDir) throws Exception {
        Files.createDirectories(tempDir.resolve("remote"));
        final String registryScope = "dual-format-smoke-" + Uuid.randomUuid();
        final String registryUrl = "mock://" + registryScope;
        final String topic = "iceberg-topic";
        try {
            final Schema schema = Schema.createRecord("Value", null, "test", false);
            schema.setFields(List.of(new Schema.Field("value", Schema.create(Schema.Type.STRING))));
            final var parsedSchema = new AvroSchema(schema);
            final var registry = MockSchemaRegistry.getClientForScope(registryScope);
            registry.register(topic + "-key", parsedSchema);
            registry.register(topic + "-value", parsedSchema);

            final var serializer = new KafkaAvroSerializer(registry);
            serializer.configure(Map.of("schema.registry.url", registryUrl), false);
            final var record = new GenericData.Record(schema);
            record.put("value", "smoke");
            final byte[] key = serializer.serialize(topic, record);
            final byte[] value = serializer.serialize(topic, record);
            serializer.close();

            final byte[] segmentBytes = kafkaBatch(key, value);
            final LogSegmentData segment = segment(localDir, segmentBytes);
            final RemoteLogSegmentMetadata metadata = metadata(topic, segmentBytes.length);

            final Map<String, Object> config = icebergConfig(registryUrl);

            try (var rsm = rsms.get()) {
                rsm.configure(config);
                rsm.copyLogSegmentData(metadata, segment);
                assertThat(rsm.fetchLogSegment(metadata, 0).readAllBytes()).isEqualTo(segmentBytes);
            }
        } finally {
            MockSchemaRegistry.dropScope(registryScope);
        }
    }

    private Map<String, Object> icebergConfig(final String registryUrl) {
        final Map<String, Object> config = commonConfig("iceberg");
        config.put("iceberg.catalog.class", InMemoryCatalog.class.getName());
        config.put("iceberg.catalog.warehouse", tempDir.resolve("warehouse").toUri().toString());
        config.put("iceberg.namespace", "smoke");
        config.put("structure.provider.class",
            "io.aiven.kafka.tieredstorage.iceberg.AvroSchemaRegistryStructureProvider");
        config.put("structure.provider.serde.schema.registry.url", registryUrl);
        return config;
    }

    private Map<String, Object> commonConfig(final String format) {
        final Map<String, Object> configs = new HashMap<>();
        configs.put("chunk.size", 1024);
        configs.put("storage.backend.class",
            "io.aiven.kafka.tieredstorage.storage.filesystem.FileSystemStorage");
        configs.put("storage.root", tempDir.resolve("remote").toString());
        configs.put("fetch.chunk.cache.class",
            "io.aiven.kafka.tieredstorage.fetch.cache.MemoryChunkCache");
        configs.put("fetch.chunk.cache.size", 1024 * 1024);
        configs.put("segment.format", format);
        return configs;
    }

    private static byte[] kafkaBatch(final byte[] key, final byte[] value) {
        // Written without Kafka's record classes, which are not the same in all the Kafka versions we build with.
        final var header = new KafkaBatchWriter.BatchHeader(
            (byte) 2, 0, 0, 0L, -1L, -1L, (short) -1, -1, -1);
        return KafkaBatchWriter.write(header, List.of(new KafkaBatchWriter.RecordData(
            1_700_000_000_000L, ByteBuffer.wrap(key), ByteBuffer.wrap(value), new Header[0])));
    }

    private static LogSegmentData segment(final Path dir, final byte[] bytes) throws Exception {
        Files.createDirectories(dir);
        final Path log = Files.write(dir.resolve("00000000000000000000.log"), bytes);
        final Path offsetIndex = Files.createFile(dir.resolve("00000000000000000000.index"));
        final Path timeIndex = Files.createFile(dir.resolve("00000000000000000000.timeindex"));
        final Path producerSnapshot = Files.createFile(dir.resolve("00000000000000000000.snapshot"));
        return new LogSegmentData(
            log, offsetIndex, timeIndex, Optional.empty(), producerSnapshot, ByteBuffer.allocate(0));
    }

    private static RemoteLogSegmentMetadata metadata(final String topic, final int size) {
        final var topicIdPartition =
            new TopicIdPartition(Uuid.randomUuid(), new TopicPartition(topic, 0));
        return new RemoteLogSegmentMetadata(
            new RemoteLogSegmentId(topicIdPartition, Uuid.randomUuid()),
            0L, 0L, 0, 0, 1L, size, Map.of(0, 0L));
    }
}
