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
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.log.remote.storage.LogSegmentData;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentId;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentMetadata;
import org.apache.kafka.server.log.remote.storage.RemoteResourceNotFoundException;
import org.apache.kafka.server.log.remote.storage.RemoteStorageException;
import org.apache.kafka.server.log.remote.storage.RemoteStorageManager;

import io.aiven.kafka.tieredstorage.iceberg.kafka.KafkaBatchWriter;
import io.aiven.kafka.tieredstorage.metrics.Metrics;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DualFormatRemoteStorageManagerTest {
    @TempDir
    Path tempDir;

    private String registryScope;
    private String registryUrl;

    @BeforeEach
    void setUp() throws Exception {
        Files.createDirectories(tempDir.resolve("remote"));
        registryScope = "dual-format-test-" + Uuid.randomUuid();
        registryUrl = "mock://" + registryScope;
    }

    @AfterEach
    void tearDown() {
        MockSchemaRegistry.dropScope(registryScope);
    }

    // The Iceberg RSM can also be configured on its own.
    static Stream<Supplier<RemoteStorageManager>> rsms() {
        return Stream.of(DualFormatRemoteStorageManager::new, IcebergRemoteStorageManager::new);
    }

    @ParameterizedTest
    @MethodSource("rsms")
    void writesAndReadsIcebergSegments(final Supplier<RemoteStorageManager> rsms,
                                       @TempDir final Path localDir) throws Exception {
        final String topic = "iceberg-topic";
        final byte[] segmentBytes = icebergBatch(topic);
        final LogSegmentData segment = segment(localDir, segmentBytes);
        final RemoteLogSegmentMetadata metadata = metadata(topic, segmentBytes.length);

        try (var rsm = rsms.get()) {
            rsm.configure(icebergConfig());
            rsm.copyLogSegmentData(metadata, segment);
            assertThat(rsm.fetchLogSegment(metadata, 0).readAllBytes()).isEqualTo(segmentBytes);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readsKafkaFormatSegmentsWhenIcebergDoesNotHaveThem(final boolean topicHasIcebergSegments,
                                                            @TempDir final Path localDir) throws Exception {
        final String topic = "mixed-topic";
        final byte[] kafkaBytes = kafkaBatch(new byte[] {1}, new byte[] {2});
        final LogSegmentData kafkaSegment = segment(localDir.resolve("kafka"), kafkaBytes);
        Files.write(kafkaSegment.offsetIndex(), new byte[] {1, 2, 3});
        final RemoteLogSegmentMetadata kafkaMetadata = metadata(topic, kafkaBytes.length);

        try (var kafkaOnly = new DualFormatRemoteStorageManager()) {
            kafkaOnly.configure(commonConfig("kafka"));
            kafkaOnly.copyLogSegmentData(kafkaMetadata, kafkaSegment);
        }

        try (var dual = new DualFormatRemoteStorageManager()) {
            dual.configure(icebergConfig());
            if (topicHasIcebergSegments) {
                final byte[] icebergBytes = icebergBatch(topic);
                dual.copyLogSegmentData(
                    metadata(topic, icebergBytes.length), segment(localDir.resolve("iceberg"), icebergBytes));
            }

            assertThat(dual.fetchLogSegment(kafkaMetadata, 0).readAllBytes()).isEqualTo(kafkaBytes);
            assertThat(dual.fetchIndex(kafkaMetadata, RemoteStorageManager.IndexType.OFFSET).readAllBytes())
                .isEqualTo(new byte[] {1, 2, 3});
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void icebergRsmReportsMissingSegmentsAsNotFound(final boolean topicHasIcebergSegments,
                                                    @TempDir final Path localDir) throws Exception {
        final String topic = "empty-topic";
        try (var rsm = new IcebergRemoteStorageManager()) {
            rsm.configure(icebergConfig());
            if (topicHasIcebergSegments) {
                final byte[] bytes = icebergBatch(topic);
                rsm.copyLogSegmentData(metadata(topic, bytes.length), segment(localDir, bytes));
            }

            final RemoteLogSegmentMetadata missing = metadata(topic, 10);
            assertThatThrownBy(() -> rsm.fetchLogSegment(missing, 0))
                .isInstanceOf(RemoteResourceNotFoundException.class);
            assertThatThrownBy(() -> rsm.fetchIndex(missing, RemoteStorageManager.IndexType.OFFSET))
                .isInstanceOf(RemoteResourceNotFoundException.class);
        }
    }

    @Test
    void icebergRsmReportsNotFoundForMissingNamespaceAndLazyMissingManifest() throws Exception {
        try (MockedConstruction<InMemoryCatalog> mocked = mockConstruction(InMemoryCatalog.class);
             var rsm = new IcebergRemoteStorageManager()) {
            rsm.configure(icebergConfig());
            final InMemoryCatalog catalog = mocked.constructed().get(0);
            final RemoteLogSegmentMetadata missing = metadata("any-topic", 10);

            when(catalog.loadTable(any())).thenThrow(new NoSuchNamespaceException("Namespace does not exist"));
            assertThatThrownBy(() -> rsm.fetchLogSegment(missing, 0))
                .isInstanceOf(RemoteResourceNotFoundException.class);
            assertThatThrownBy(() -> rsm.fetchIndex(missing, RemoteStorageManager.IndexType.OFFSET))
                .isInstanceOf(RemoteResourceNotFoundException.class);

            final InputFile missingFile = mock(InputFile.class);
            when(missingFile.exists()).thenReturn(false);
            final FileIO io = mock(FileIO.class);
            when(io.newInputFile(anyString())).thenReturn(missingFile);
            final Table table = mock(Table.class);
            when(table.location()).thenReturn("s3://bucket/table");
            when(table.io()).thenReturn(io);
            doReturn(table).when(catalog).loadTable(any());
            assertThatThrownBy(() -> rsm.fetchLogSegment(missing, 0))
                .isInstanceOf(RemoteResourceNotFoundException.class);
            assertThatThrownBy(() -> rsm.fetchIndex(missing, RemoteStorageManager.IndexType.OFFSET))
                .isInstanceOf(RemoteResourceNotFoundException.class);
        }
    }

    @Test
    void icebergRsmWrapsOtherCatalogFailuresAsRemoteStorageException() throws Exception {
        try (MockedConstruction<InMemoryCatalog> mocked = mockConstruction(InMemoryCatalog.class);
             var rsm = new IcebergRemoteStorageManager()) {
            rsm.configure(icebergConfig());
            when(mocked.constructed().get(0).loadTable(any())).thenThrow(new ForbiddenException("Access denied"));
            final RemoteLogSegmentMetadata metadata = metadata("any-topic", 10);

            assertThatThrownBy(() -> rsm.fetchLogSegment(metadata, 0))
                .isInstanceOf(RemoteStorageException.class)
                .isNotInstanceOf(RemoteResourceNotFoundException.class)
                .hasCauseInstanceOf(ForbiddenException.class);
            assertThatThrownBy(() -> rsm.fetchIndex(metadata, RemoteStorageManager.IndexType.OFFSET))
                .isInstanceOf(RemoteStorageException.class)
                .isNotInstanceOf(RemoteResourceNotFoundException.class)
                .hasCauseInstanceOf(ForbiddenException.class);
        }
    }

    @Test
    void icebergRsmRecordsFetchMetricOnlyWhenSegmentExists(@TempDir final Path localDir) throws Exception {
        final String topic = "metrics-topic";
        final Metrics metrics = mock(Metrics.class);
        try (var rsm = new IcebergRemoteStorageManager(Time.SYSTEM, metrics)) {
            rsm.configure(icebergConfig());

            final RemoteLogSegmentMetadata missing = metadata(topic, 10);
            assertThatThrownBy(() -> rsm.fetchLogSegment(missing, 0))
                .isInstanceOf(RemoteResourceNotFoundException.class);
            verify(metrics, never()).recordSegmentFetch(any(), anyLong());

            final byte[] bytes = icebergBatch(topic);
            final RemoteLogSegmentMetadata present = metadata(topic, bytes.length);
            rsm.copyLogSegmentData(present, segment(localDir, bytes));
            assertThat(rsm.fetchLogSegment(present, 0).readAllBytes()).isEqualTo(bytes);
            verify(metrics).recordSegmentFetch(present.topicIdPartition().topicPartition(), bytes.length);
        }
    }

    private Map<String, Object> icebergConfig() {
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

    private byte[] icebergBatch(final String topic) throws Exception {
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
        return kafkaBatch(key, value);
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
