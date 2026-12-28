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

package io.aiven.kafka.tieredstorage.storage;

import java.io.InputStream;

public interface ObjectUploader {
    /**
     * @param inputStream content to upload. Not closed as part of the upload.
     * @param key         path to an object within a storage backend.
     * @return number of bytes uploaded
     */
    long upload(InputStream inputStream, ObjectKey key) throws StorageBackendException;

    /**
     * Same as {@link #upload(InputStream, ObjectKey)}, with the expected size of the content so that a backend can
     * size its upload buffers up front. The hint is only an estimate: the whole stream is uploaded whatever its size.
     *
     * @param inputStream content to upload. Not closed as part of the upload.
     * @param key         path to an object within a storage backend.
     * @param sizeHint    expected number of bytes in {@code inputStream}, or a non-positive value if unknown.
     * @return number of bytes uploaded
     */
    default long upload(final InputStream inputStream, final ObjectKey key, final long sizeHint)
        throws StorageBackendException {
        return upload(inputStream, key);
    }
}
