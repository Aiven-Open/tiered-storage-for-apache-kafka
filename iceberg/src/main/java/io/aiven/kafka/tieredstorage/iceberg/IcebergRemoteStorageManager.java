/*
 * Copyright 2025 Aiven Oy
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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.log.remote.storage.LogSegmentData;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentMetadata;
import org.apache.kafka.server.log.remote.storage.RemoteResourceNotFoundException;
import org.apache.kafka.server.log.remote.storage.RemoteStorageException;
import org.apache.kafka.server.log.remote.storage.RemoteStorageManager;
import org.apache.kafka.storage.internals.log.OffsetIndex;

import io.aiven.kafka.tieredstorage.ObjectKeyFactory;
import io.aiven.kafka.tieredstorage.config.RemoteStorageManagerConfig;
import io.aiven.kafka.tieredstorage.iceberg.data.IcebergWriter;
import io.aiven.kafka.tieredstorage.iceberg.data.ParquetAvroValueReaders;
import io.aiven.kafka.tieredstorage.iceberg.data.RowSchema;
import io.aiven.kafka.tieredstorage.iceberg.kafka.KafkaBatch;
import io.aiven.kafka.tieredstorage.iceberg.kafka.KafkaLogReader;
import io.aiven.kafka.tieredstorage.iceberg.kafka.KafkaRecord;
import io.aiven.kafka.tieredstorage.iceberg.manifest.DataFileMetadata;
import io.aiven.kafka.tieredstorage.iceberg.manifest.SegmentManifestReader;
import io.aiven.kafka.tieredstorage.iceberg.manifest.SegmentManifestWriter;
import io.aiven.kafka.tieredstorage.metadata.SegmentCustomMetadataBuilder;
import io.aiven.kafka.tieredstorage.metadata.SegmentCustomMetadataField;
import io.aiven.kafka.tieredstorage.metadata.SegmentCustomMetadataSerde;
import io.aiven.kafka.tieredstorage.metrics.Metrics;
import io.aiven.kafka.tieredstorage.storage.BytesRange;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static io.aiven.kafka.tieredstorage.config.RemoteStorageManagerConfig.METRICS_NUM_SAMPLES_CONFIG;
import static io.aiven.kafka.tieredstorage.config.RemoteStorageManagerConfig.METRICS_RECORDING_LEVEL_CONFIG;
import static io.aiven.kafka.tieredstorage.config.RemoteStorageManagerConfig.METRICS_SAMPLE_WINDOW_MS_CONFIG;

public class IcebergRemoteStorageManager implements RemoteStorageManager {
    private static final Logger LOG = LoggerFactory.getLogger(IcebergRemoteStorageManager.class);

    private final Time time;
    private Metrics metrics;
    private final boolean metricsInjected;

    private Catalog catalog;
    private IcebergTableManager icebergTableManager;
    private ObjectKeyFactory objectKeyFactory;
    private Set<SegmentCustomMetadataField> customMetadataFields;
    private SegmentCustomMetadataSerde customMetadataSerde;
    private Namespace icebergNamespace;
    private StructureProvider structureProvider;

    public IcebergRemoteStorageManager() {
        this.time = Time.SYSTEM;
        this.metricsInjected = false;
    }

    // Reports into metrics owned by the caller, which closes them.
    IcebergRemoteStorageManager(final Time time, final Metrics metrics) {
        this.time = time;
        this.metrics = metrics;
        this.metricsInjected = true;
    }

    static Metrics newMetrics(final Time time, final RemoteStorageManagerConfig config) {
        final MetricConfig metricConfig = new MetricConfig()
            .samples(config.getInt(METRICS_NUM_SAMPLES_CONFIG))
            .timeWindow(config.getLong(METRICS_SAMPLE_WINDOW_MS_CONFIG), TimeUnit.MILLISECONDS)
            .recordLevel(Sensor.RecordingLevel.forName(config.getString(METRICS_RECORDING_LEVEL_CONFIG)));
        return new Metrics(time, metricConfig);
    }

    @Override
    public void configure(final Map<String, ?> configs) {
        final RemoteStorageManagerConfig config = new RemoteStorageManagerConfig(configs);
        if (!metricsInjected) {
            metrics = newMetrics(time, config);
        }

        this.customMetadataFields = config.customMetadataKeysIncluded();
        this.customMetadataSerde = new SegmentCustomMetadataSerde();

        this.objectKeyFactory = new ObjectKeyFactory(config.keyPrefix(), config.keyPrefixMask());
        final IcebergConfig icebergConfig = new IcebergConfig(config.originals());
        this.catalog = icebergConfig.icebergCatalog();
        this.structureProvider = icebergConfig.structureProvider();
        this.icebergTableManager = new IcebergTableManager(catalog);
        this.icebergNamespace = icebergConfig.icebergNamespace();
        LOG.info("IcebergRemoteStorageManager initialized successfully");
    }

    @Override
    public Optional<RemoteLogSegmentMetadata.CustomMetadata> copyLogSegmentData(
        final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
        final LogSegmentData logSegmentData) throws RemoteStorageException {
        try {
            Objects.requireNonNull(remoteLogSegmentMetadata, "remoteLogSegmentId must not be null");
            Objects.requireNonNull(logSegmentData, "logSegmentData must not be null");
            final String topicName =
                remoteLogSegmentMetadata.remoteLogSegmentId().topicIdPartition().topicPartition().topic();

            LOG.info("Copying log segment data, metadata: {}", remoteLogSegmentMetadata);
            final TopicPartition topicPartition =
                remoteLogSegmentMetadata.remoteLogSegmentId().topicIdPartition().topicPartition();
            final long startedMs = time.milliseconds();

            final LogSegmentProcessingResult processingResult = processLogSegment(
                remoteLogSegmentMetadata, logSegmentData, topicName);

            final Transaction transaction = processingResult.table().newTransaction();
            final AppendFiles appendFiles = transaction.newAppend();
            processingResult.dataFiles().forEach(appendFiles::appendFile);
            appendFiles.commit();

            final Table table = processingResult.table();
            final Snapshot snapshot = table.currentSnapshot();
            final OutputFile manifestOutputFile =
                table.io().newOutputFile(
                    table.location() + "/metadata/" + remoteLogSegmentMetadata.remoteLogSegmentId().id() + ".puffin");

            final List<DataFileMetadata> list =
                processingResult.dataFilePaths().stream()
                    .map(location -> new DataFileMetadata(location,
                        processingResult.keySchemaId(),
                        processingResult.valueSchemaId(),
                        remoteLogSegmentMetadata.startOffset(), 0L))
                    .toList();
            final SegmentManifestWriter manifestWriter;
            try (final SegmentManifestWriter writer = new SegmentManifestWriter(manifestOutputFile,
                snapshot.snapshotId(),
                snapshot.sequenceNumber())) {
                writer.writeOffsetIndex(Files.readAllBytes(logSegmentData.offsetIndex()));
                writer.writeTimestampIndex(Files.readAllBytes(logSegmentData.timeIndex()));
                writer.writeProducerSnapshotIndex(Files.readAllBytes(logSegmentData.producerSnapshotIndex()));
                if (logSegmentData.transactionIndex().isPresent()) {
                    writer.writeTransactionIndex(Files.readAllBytes(logSegmentData.transactionIndex().get()));
                }
                writer.writeLeaderEpochIndex(logSegmentData.leaderEpochIndex().array());
                writer.writeFileList(list);
                manifestWriter = writer;
            }
            final GenericStatisticsFile statisticsFile = manifestWriter.toStatisticsFile();
            transaction.updateStatistics().setStatistics(statisticsFile).commit();
            transaction.commitTransaction();
            final var customMetadataBuilder =
                new SegmentCustomMetadataBuilder(customMetadataFields, objectKeyFactory,
                    remoteLogSegmentMetadata);
            customMetadataBuilder.addUploadResult(ObjectKeyFactory.Suffix.MANIFEST,
                statisticsFile.fileSizeInBytes());
            metrics.recordObjectUpload(topicPartition, ObjectKeyFactory.Suffix.MANIFEST,
                statisticsFile.fileSizeInBytes());
            metrics.recordSegmentCopyTime(topicPartition, startedMs, time.milliseconds());
            LOG.info("Segment file data successfully appended to Iceberg table");
            return buildCustomMetadata(customMetadataBuilder);

        } catch (final Throwable e) {
            LOG.error("Error copying log segment data", e);
            throw new RemoteStorageException(e);
        }
    }

    private LogSegmentProcessingResult processLogSegment(
        final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
        final LogSegmentData logSegmentData,
        final String topicName) throws Exception {

        LOG.debug("Converting segment file into Iceberg, path: {}", logSegmentData.logSegment());

        final OffsetIndex offsetIndex = new OffsetIndex(logSegmentData.offsetIndex().toFile(),
            remoteLogSegmentMetadata.startOffset());

        IcebergWriter writer = null;
        Integer keySchemaId = null;
        Integer valueSchemaId = null;
        Table table = null;

        if (catalog.tableExists(TableIdentifier.of(icebergNamespace, topicName))) {
            table = catalog.loadTable(TableIdentifier.of(icebergNamespace, topicName));
        }

        try (final KafkaLogReader log = KafkaLogReader.open(logSegmentData.logSegment())) {
            while (log.hasNext()) {
                final KafkaBatch batch = log.next();
                for (final KafkaRecord record : batch.records()) {
                    final ParsedRecord parsedRecord = extractRecordData(record, topicName);

                    keySchemaId = parsedRecord.keySchemaId();
                    valueSchemaId = parsedRecord.valueSchemaId();

                    if (writer == null) {
                        final TableIdentifier tableIdentifier = TableIdentifier.of(icebergNamespace, topicName);
                        table = icebergTableManager.getOrCreateTable(tableIdentifier, parsedRecord.recordSchema());
                        writer = new IcebergWriter(table);
                    }

                    writeRecordToIceberg(writer, remoteLogSegmentMetadata, batch, parsedRecord, offsetIndex);
                }
            }
        } catch (final IOException e) {
            LOG.error("Error processing log segment", e);
            throw new RemoteStorageException(e);
        }

        final List<DataFile> dataFiles = writer.complete();
        final List<String> dataFilePaths = dataFiles.stream()
            .map(ContentFile::location)
            .toList();

        return new LogSegmentProcessingResult(table, dataFiles, dataFilePaths, keySchemaId, valueSchemaId);
    }

    private ParsedRecord extractRecordData(
        final KafkaRecord record,
        final String topicName) throws Exception {

        final byte[] rawKey = new byte[record.keySize()];
        record.key().get(rawKey);
        final byte[] rawValue = new byte[record.valueSize()];
        record.value().get(rawValue);

        final SchemaAndId keySchema = getSchema(rawKey);
        final SchemaAndId valueSchema = getSchema(rawValue);

        final Object keyRecord = structureProvider.deserializeKey(topicName, null, rawKey);
        final Object valueRecord = structureProvider.deserializeValue(topicName, null, rawValue);

        final Schema recordSchema = RowSchema.createRowSchema(keySchema.schema, valueSchema.schema);

        return new ParsedRecord(
            record.offset(),
            record.timestamp(),
            keySchema.schemaId,
            rawKey,
            keyRecord,
            valueSchema.schemaId,
            rawValue,
            valueRecord,
            recordSchema,
            record.headers()
        );
    }

    private record ParsedRecord(
        long recordOffset,
        long recordTimestamp,
        Integer keySchemaId,
        byte[] rawKey,
        Object keyRecord,
        Integer valueSchemaId,
        byte[] rawValue,
        Object valueRecord,
        Schema recordSchema,
        Header[] headers
    ) {
    }

    private SchemaAndId getSchema(final byte[] value) throws IOException {
        final int schemaId = getSchemaId(value);
        ParsedSchema schema = null;
        try {
            schema = structureProvider.getSchemaById(schemaId);
        } catch (final RestClientException ignore) {
            //writing raw value if schema is not found
        }

        if (schema == null) {
            return new SchemaAndId(Schema.createUnion(Schema.create(Schema.Type.BYTES),
                Schema.create(Schema.Type.NULL)), schemaId);
        } else {
            return new SchemaAndId(Schema.createUnion((Schema) schema.rawSchema(), Schema.create(Schema.Type.NULL)),
                schemaId);
        }
    }

    private record SchemaAndId(Schema schema, Integer schemaId) { }

    private void writeRecordToIceberg(
        final IcebergWriter writer,
        final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
        final KafkaBatch batch,
        final ParsedRecord parsedRecord,
        final OffsetIndex offsetIndex
    ) throws Exception {
        final GenericData.Record kafkaPart = new GenericData.Record(RowSchema.KAFKA);
        kafkaPart.put(RowSchema.Fields.PARTITION,
            remoteLogSegmentMetadata.topicIdPartition().topicPartition().partition());
        kafkaPart.put(RowSchema.Fields.OFFSET, parsedRecord.recordOffset());
        kafkaPart.put(RowSchema.Fields.TIMESTAMP, parsedRecord.recordTimestamp());
        // indexValue() is the position; the field is private in newer Kafka versions
        kafkaPart.put(RowSchema.Fields.BATCH_BYTE_OFFSET, (int) offsetIndex.lookup(batch.baseOffset()).indexValue());
        kafkaPart.put(RowSchema.Fields.BATCH_BASE_OFFSET, batch.baseOffset());
        kafkaPart.put(RowSchema.Fields.BATCH_PARTITION_LEADER_EPOCH, batch.partitionLeaderEpoch());
        kafkaPart.put(RowSchema.Fields.BATCH_MAGIC, batch.magic());
        kafkaPart.put(RowSchema.Fields.BATCH_TIMESTAMP_TYPE, batch.timestampTypeId());
        kafkaPart.put(RowSchema.Fields.BATCH_COMPRESSION_TYPE, batch.compressionTypeId());
        kafkaPart.put(RowSchema.Fields.BATCH_MAX_TIMESTAMP, batch.maxTimestamp());
        kafkaPart.put(RowSchema.Fields.BATCH_PRODUCER_ID, batch.producerId());
        kafkaPart.put(RowSchema.Fields.BATCH_PRODUCER_EPOCH, batch.producerEpoch());
        kafkaPart.put(RowSchema.Fields.BATCH_BASE_SEQUENCE, batch.baseSequence());

        final GenericData.Record finalRecord = new GenericData.Record(parsedRecord.recordSchema());
        finalRecord.put("kafka", kafkaPart);
        if (parsedRecord.keyRecord() != null) {
            finalRecord.put("key", parsedRecord.keyRecord());
        } else {
            finalRecord.put("key_raw", parsedRecord.rawKey);
        }
        if (parsedRecord.keyRecord() != null) {
            finalRecord.put("value", parsedRecord.valueRecord());
        } else {
            finalRecord.put("value_raw", parsedRecord.rawValue);
        }
        finalRecord.put("headers",
                Arrays.stream(parsedRecord.headers()).map(header -> {
                    final GenericData.Record record = new GenericData.Record(RowSchema.HEADER);
                    record.put(RowSchema.Fields.HEADER_KEY, header.key());
                    record.put(RowSchema.Fields.HEADER_VALUE, header.value());
                    return record;
                }).toList());
        writer.write(finalRecord);
    }

    private record LogSegmentProcessingResult(
        Table table,
        List<DataFile> dataFiles,
        List<String> dataFilePaths,
        Integer keySchemaId,
        Integer valueSchemaId) {}

    private static int getSchemaId(final byte[] value) {
        final ByteBuffer buffer = ByteBuffer.wrap(value);
        buffer.get();
        return buffer.getInt();
    }

    private Optional<RemoteLogSegmentMetadata.CustomMetadata> buildCustomMetadata(
        final SegmentCustomMetadataBuilder customMetadataBuilder
    ) {
        final var customFields = customMetadataBuilder.build();
        if (!customFields.isEmpty()) {
            final var customMetadataBytes = customMetadataSerde.serialize(customFields);
            return Optional.of(new RemoteLogSegmentMetadata.CustomMetadata(customMetadataBytes));
        } else {
            return Optional.empty();
        }
    }

    @Override
    public InputStream fetchLogSegment(final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
                                       final int startPosition) throws RemoteStorageException {
        return fetchLogSegment(
            remoteLogSegmentMetadata, startPosition, remoteLogSegmentMetadata.segmentSizeInBytes() - 1);
    }

    @Override
    public InputStream fetchLogSegment(final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
                                       final int startPosition,
                                       final int endPosition) throws RemoteStorageException {
        final BytesRange range = BytesRange.of(
            startPosition,
            Math.min(endPosition, remoteLogSegmentMetadata.segmentSizeInBytes() - 1)
        );
        return fetchLogSegment(remoteLogSegmentMetadata, range);
    }

    private InputStream fetchLogSegment(final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
                                        final BytesRange range)
        throws RemoteStorageException {
        final int startPosition = range.firstPosition();
        LOG.info("fetchLogSegment from position {}", startPosition);
        final String topic = remoteLogSegmentMetadata.topicIdPartition().topic();

        try {
            final Table table = loadTable(topic);
            // TODO read only files that contain startPosition
            final List<DataFileMetadata> remoteFilePaths;
            try (final SegmentManifestReader manifestReader = openManifest(table, remoteLogSegmentMetadata)) {
                remoteFilePaths = manifestReader.readFileList();
            }
            metrics.recordSegmentFetch(remoteLogSegmentMetadata.topicIdPartition().topicPartition(), range.size());
            final RecordBatchGrouper recordBatchGrouper =
                new RecordBatchGrouper(new MultiFileReader(remoteFilePaths, dataFileMetadata -> {
                    final FileIO io = table.io();

                    final Schema valueSchema;
                    final Schema keySchema;
                    try {
                        keySchema =
                            (Schema) structureProvider.getSchemaById(dataFileMetadata.keySchemaId()).rawSchema();
                        valueSchema =
                            (Schema) structureProvider.getSchemaById(dataFileMetadata.valueSchemaId()).rawSchema();

                    } catch (final RestClientException e) {
                        throw new RuntimeException(e);
                    }

                    final Schema recordSchema = RowSchema.createRowSchema(keySchema, valueSchema);

                    return Parquet.read(io.newInputFile(dataFileMetadata.location()))
                        .project(table.schema())
                        .createReaderFunc((s, mt) -> ParquetAvroValueReaders.buildReader(s, mt, recordSchema))
                        .filter(Expressions.greaterThanOrEqual("kafka.batch_byte_offset", startPosition))
                        .build();
                }));
            return new LazySequenceInputStream(new BatchEnumeration(recordBatchGrouper, this.structureProvider, topic));
        } catch (final RemoteStorageException e) {
            throw e;
        } catch (final IOException e) {
            LOG.error("Failed to read remote data", e);
            throw new RemoteStorageException(e);
        } catch (final Exception e) {
            throw new RemoteStorageException(e);
        }
    }

    private static SegmentManifestReader openManifest(
        final Table table,
        final RemoteLogSegmentMetadata metadata
    ) throws RemoteResourceNotFoundException {
        final String location =
            table.location() + "/metadata/" + metadata.remoteLogSegmentId().id() + ".puffin";
        final String notFoundMessage = "Segment manifest " + location + " not found";
        try {
            // Depending on the FileIO, a missing file shows up here or in exists().
            final InputFile file = table.io().newInputFile(location);
            if (!file.exists()) {
                throw new RemoteResourceNotFoundException(notFoundMessage);
            }
            return new SegmentManifestReader(file);
        } catch (final NotFoundException e) {
            throw new RemoteResourceNotFoundException(notFoundMessage, e);
        }
    }

    private Table loadTable(final String topic) throws RemoteResourceNotFoundException {
        try {
            return catalog.loadTable(TableIdentifier.of(icebergNamespace, topic));
        } catch (final NoSuchTableException | NoSuchNamespaceException e) {
            throw new RemoteResourceNotFoundException(e);
        }
    }

    private static class LazySequenceInputStream extends SequenceInputStream {
        private final BatchEnumeration closeableEnumeration;

        LazySequenceInputStream(final BatchEnumeration e) {
            super(e);
            this.closeableEnumeration = e;
        }

        public void close() throws IOException {
            closeableEnumeration.close();
            super.close();
        }
    }

    @Override
    public InputStream fetchIndex(
        final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
        final IndexType indexType
    ) throws RemoteStorageException {
        final String topicName = remoteLogSegmentMetadata.topicIdPartition().topic();
        try (final SegmentManifestReader manifestReader =
                 openManifest(loadTable(topicName), remoteLogSegmentMetadata)) {

            return switch (indexType) {
                case OFFSET -> toInputStream(manifestReader.readOffsetIndex());
                case TIMESTAMP -> toInputStream(manifestReader.readTimestampIndex());
                case PRODUCER_SNAPSHOT -> toInputStream(manifestReader.readProducerSnapshotIndex());
                case TRANSACTION -> toInputStream(manifestReader.readTransactionIndex());
                case LEADER_EPOCH -> toInputStream(manifestReader.readLeaderEpochIndex());
            };
        } catch (final RemoteStorageException e) {
            throw e;
        } catch (final Exception e) {
            throw new RemoteStorageException(e);
        }
    }

    private static InputStream toInputStream(final ByteBuffer buffer) {
        if (buffer == null) {
            return InputStream.nullInputStream();
        } else {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            return new ByteArrayInputStream(bytes);
        }
    }

    @Override
    public void deleteLogSegmentData(final RemoteLogSegmentMetadata remoteLogSegmentMetadata) {
        //No-op for now, considering that Iceberg further manages the data.
    }

    @Override
    public void close() throws IOException {
        if (metrics != null && !metricsInjected) {
            metrics.close();
        }
    }
}
