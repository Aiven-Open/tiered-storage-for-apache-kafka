/*
 * Copyright 2023 Aiven Oy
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

import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.log.remote.storage.LogSegmentData;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentMetadata;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentMetadata.CustomMetadata;
import org.apache.kafka.server.log.remote.storage.RemoteStorageException;
import org.apache.kafka.server.log.remote.storage.RemoteStorageManager;

import io.aiven.kafka.tieredstorage.config.RemoteStorageManagerConfig;
import io.aiven.kafka.tieredstorage.metrics.Metrics;

/**
 * Delegates to the core {@link io.aiven.kafka.tieredstorage.RemoteStorageManager} (Kafka segment format)
 * and the {@link IcebergRemoteStorageManager} (Iceberg segment format), sharing one set of metrics.
 *
 * <p>With {@code segment.format=iceberg}, segments are written as Iceberg and reads fall back
 * to the Kafka format when the Iceberg table, namespace, or segment manifest is absent.
 * With {@code segment.format=kafka}, only the core RSM is used.
 */
public class DualFormatRemoteStorageManager implements RemoteStorageManager {
    private final Time time = Time.SYSTEM;
    private Metrics metrics;

    private SegmentFormat segmentFormat;
    private io.aiven.kafka.tieredstorage.RemoteStorageManager kafkaRsm;
    private IcebergRemoteStorageManager icebergRsm;
    private InternalRemoteStorageManagerSelector irsmSelector;

    @Override
    public void configure(final Map<String, ?> configs) {
        Objects.requireNonNull(configs, "configs must not be null");
        final RemoteStorageManagerConfig config = new RemoteStorageManagerConfig(configs);
        metrics = IcebergRemoteStorageManager.newMetrics(time, config);

        segmentFormat = new IcebergConfig(configs).segmentFormat();

        final Map<String, Object> kafkaConfigs = new HashMap<>(configs);
        kafkaConfigs.remove("segment.format");
        kafkaRsm = new io.aiven.kafka.tieredstorage.RemoteStorageManager(time, metrics);
        kafkaRsm.configure(kafkaConfigs);
        if (segmentFormat == SegmentFormat.ICEBERG) {
            icebergRsm = new IcebergRemoteStorageManager(time, metrics);
            icebergRsm.configure(configs);
        }
        irsmSelector = new InternalRemoteStorageManagerSelector(segmentFormat, kafkaRsm, icebergRsm);
    }

    @Override
    public Optional<CustomMetadata> copyLogSegmentData(
        final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
        final LogSegmentData logSegmentData
    ) throws RemoteStorageException {
        return switch (segmentFormat) {
            case KAFKA -> kafkaRsm.copyLogSegmentData(remoteLogSegmentMetadata, logSegmentData);
            case ICEBERG -> icebergRsm.copyLogSegmentData(remoteLogSegmentMetadata, logSegmentData);
        };
    }

    @Override
    public InputStream fetchLogSegment(
        final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
        final int startPosition
    ) throws RemoteStorageException {
        return fetchLogSegment(
            remoteLogSegmentMetadata, startPosition, remoteLogSegmentMetadata.segmentSizeInBytes() - 1);
    }

    @Override
    public InputStream fetchLogSegment(
        final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
        final int startPosition,
        final int endPosition
    ) throws RemoteStorageException {
        return irsmSelector
            .call(rsm -> rsm.fetchLogSegment(remoteLogSegmentMetadata, startPosition, endPosition));
    }

    @Override
    public InputStream fetchIndex(
        final RemoteLogSegmentMetadata remoteLogSegmentMetadata,
        final IndexType indexType
    ) throws RemoteStorageException {
        return irsmSelector.call(rsm -> rsm.fetchIndex(remoteLogSegmentMetadata, indexType));
    }

    @Override
    public void deleteLogSegmentData(final RemoteLogSegmentMetadata remoteLogSegmentMetadata)
        throws RemoteStorageException {
        // TODO expose segment format in custom metadata to avoid double deletion
        // TODO call icebergRsm.deleteLogSegmentData when implemented
        kafkaRsm.deleteLogSegmentData(remoteLogSegmentMetadata);
    }

    @Override
    public void close() throws IOException {
        if (metrics != null) {
            metrics.close();
        }
        if (kafkaRsm != null) {
            kafkaRsm.close();
        }
        if (icebergRsm != null) {
            icebergRsm.close();
        }
    }
}
