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

package io.aiven.kafka.tieredstorage.jmh;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

import io.aiven.kafka.tieredstorage.storage.BytesRange;
import io.aiven.kafka.tieredstorage.storage.ObjectKey;
import io.aiven.kafka.tieredstorage.storage.StorageBackendException;
import io.aiven.kafka.tieredstorage.storage.gcs.GcsStorage;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.IterationParams;

/**
 * Reads one object or byte range with GcsStorage, the reads RemoteStorageManager makes per fetch.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(3)
@Warmup(iterations = 3, time = 10)
@Measurement(iterations = 5, time = 30)
public class GcsFetchBenchmark {

    private static final String MARKER = "jmh-benchmark-data";

    private static final int GCS_CHUNK_SIZE = 8 * 1024 * 1024;

    private static final int MANIFEST_SIZE = 2048;

    private static final int INDEX_SIZE = 256 * 1024;

    // A 4 MiB chunk after AES-GCM: 12 B IV and 16 B tag.
    private static final int CHUNK_SIZE = 4 * 1024 * 1024 + 28;

    private static final int LOG_SIZE = 16 * 1024 * 1024;

    private static final LongAdder OPS = new LongAdder();

    @Param({"manifest", "index", "chunk"})
    public String object;

    private Storage storage;

    private String bucket;

    private String trialPath;

    private GcsStorage gcs;

    private ObjectKey manifestKey;

    private ObjectKey logKey;

    @Setup(Level.Trial)
    public void setUp() throws IOException {
        bucket = System.getProperty("bench.gcs.bucket", "");
        if (bucket.isEmpty()) {
            throw new IllegalStateException("Set the bucket with -PgcsBucketName=<bucket>");
        }
        storage = openBucket();
        trialPath = claimTrialPath();
        final String manifestName = trialPath + "/segment.rsm-manifest";
        final String logName = trialPath + "/segment.log";
        manifestKey = () -> manifestName;
        logKey = () -> logName;
        final Random random = new Random(LOG_SIZE);
        final byte[] manifest = new byte[MANIFEST_SIZE];
        random.nextBytes(manifest);
        storage.create(BlobInfo.newBuilder(BlobId.of(bucket, manifestName)).build(), manifest);
        final byte[] log = new byte[LOG_SIZE];
        random.nextBytes(log);
        storage.create(BlobInfo.newBuilder(BlobId.of(bucket, logName)).build(), log);
        gcs = new GcsStorage();
        gcs.configure(gcsConfig());
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        gcs.close();
        deleteTrial();
    }

    @Setup(Level.Iteration)
    public void startIteration(final BenchmarkParams params, final IterationParams iteration) throws IOException {
        OPS.reset();
        logIteration("start", params, iteration);
    }

    @TearDown(Level.Iteration)
    public void endIteration(final BenchmarkParams params, final IterationParams iteration) throws IOException {
        logIteration("end", params, iteration);
    }

    @Benchmark
    public long fetch() throws IOException, StorageBackendException {
        final int expected;
        final InputStream stream;
        switch (object) {
            case "manifest" -> {
                expected = MANIFEST_SIZE;
                stream = gcs.fetch(manifestKey);
            }
            case "index" -> {
                expected = INDEX_SIZE;
                stream = gcs.fetch(logKey, BytesRange.ofFromPositionAndSize(0, INDEX_SIZE));
            }
            default -> {
                expected = CHUNK_SIZE;
                final int chunk = ThreadLocalRandom.current().nextInt(LOG_SIZE / CHUNK_SIZE);
                stream = gcs.fetch(logKey, BytesRange.ofFromPositionAndSize(chunk * CHUNK_SIZE, CHUNK_SIZE));
            }
        }
        final long read;
        try (final InputStream in = stream) {
            read = in.transferTo(OutputStream.nullOutputStream());
        }
        if (read != expected) {
            throw new IllegalStateException("Read " + read + " bytes instead of " + expected);
        }
        OPS.increment();
        return read;
    }

    private Map<String, Object> gcsConfig() {
        final Map<String, Object> config = new HashMap<>();
        config.put("gcs.bucket.name", bucket);
        final String credentials = System.getProperty("bench.gcs.credentials", "");
        if (credentials.isEmpty()) {
            config.put("gcs.credentials.default", "true");
        } else {
            config.put("gcs.credentials.path", credentials);
        }
        config.put("gcs.resumable.upload.chunk.size", Integer.toString(GCS_CHUNK_SIZE));
        return config;
    }

    private Storage openBucket() throws IOException {
        final String credentials = System.getProperty("bench.gcs.credentials", "");
        if (credentials.isEmpty()) {
            return StorageOptions.newBuilder().setCredentials(GoogleCredentials.getApplicationDefault()).build()
                .getService();
        }
        try (final InputStream in = Files.newInputStream(Path.of(credentials))) {
            return StorageOptions.newBuilder().setCredentials(GoogleCredentials.fromStream(in)).build().getService();
        }
    }

    private String claimTrialPath() {
        final String basePath = System.getProperty("bench.gcs.base_path", "jmh-kafka").replaceAll("^/+|/+$", "");
        final BlobId marker = BlobId.of(bucket, basePath + "/" + MARKER);
        if (storage.get(marker) == null) {
            final boolean hasData = storage.list(bucket, Storage.BlobListOption.prefix(basePath + "/"),
                Storage.BlobListOption.pageSize(1)).getValues().iterator().hasNext();
            if (hasData) {
                throw new IllegalStateException("gs://" + bucket + "/" + basePath + "/ has data but no " + MARKER
                    + " object. Choose an empty gcsBasePath.");
            }
            storage.create(BlobInfo.newBuilder(marker).build(), new byte[0]);
        }
        return basePath + "/" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))
            + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private void deleteTrial() {
        final List<BlobId> blobs = new ArrayList<>();
        storage.list(bucket, Storage.BlobListOption.prefix(trialPath + "/")).iterateAll()
            .forEach(blob -> blobs.add(blob.getBlobId()));
        for (int i = 0; i < blobs.size(); i += 100) {
            storage.delete(blobs.subList(i, Math.min(i + 100, blobs.size())));
        }
    }

    // jmhHumongous matches these lines with the GC log by time.
    private static void logIteration(final String event, final BenchmarkParams params,
                                     final IterationParams iteration) throws IOException {
        final String trialLog = System.getProperty("bench.trial_log", "");
        if (trialLog.isEmpty()) {
            return;
        }
        final StringBuilder line = new StringBuilder()
            .append(System.currentTimeMillis()).append(' ').append(ProcessHandle.current().pid()).append(' ')
            .append(event).append(' ').append(iteration.getType()).append(' ')
            .append(params.getBenchmark()).append(' ');
        for (final String key : new TreeSet<>(params.getParamsKeys())) {
            line.append(key).append('=').append(params.getParam(key)).append(',');
        }
        line.append("threads=").append(params.getThreads());
        if ("end".equals(event)) {
            line.append(" ops=").append(OPS.sum());
        }
        Files.writeString(Path.of(trialLog), line.append('\n'), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }
}
