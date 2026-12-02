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

import org.apache.kafka.common.utils.Time;

import io.aiven.kafka.tieredstorage.InternalRemoteStorageManager;
import io.aiven.kafka.tieredstorage.RemoteStorageManager;
import io.aiven.kafka.tieredstorage.config.RemoteStorageManagerConfig;

import org.slf4j.Logger;

/**
 * The {@link RemoteStorageManager} with the Iceberg segment format support.
 *
 * <p>With {@code segment.format=iceberg}, segments are written as Iceberg and reads fall back
 * to the Kafka format when the Iceberg segment manifest is absent.
 * With {@code segment.format=kafka}, it behaves as the plain {@link RemoteStorageManager}.
 */
public class DualFormatRemoteStorageManager extends RemoteStorageManager {
    @Override
    protected InternalRemoteStorageManager createIcebergRsm(
        final Logger log, final Time time, final RemoteStorageManagerConfig config
    ) {
        return new IcebergRemoteStorageManager(log, time, config);
    }
}
