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

package io.aiven.kafka.tieredstorage;

import java.nio.file.Path;
import java.util.Map;

import org.apache.kafka.common.config.ConfigException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RemoteStorageManagerIcebergFormatTest {
    @TempDir
    Path tempDir;

    @Test
    void failsWithoutIcebergSupport() {
        final var rsm = new RemoteStorageManager();
        assertThatThrownBy(() -> rsm.configure(Map.of(
            "chunk.size", 1024,
            "storage.backend.class", "io.aiven.kafka.tieredstorage.storage.filesystem.FileSystemStorage",
            "storage.root", tempDir.toString(),
            "segment.format", "iceberg"
        ))).isInstanceOf(ConfigException.class)
            .hasMessageContaining("DualFormatRemoteStorageManager");
    }
}
