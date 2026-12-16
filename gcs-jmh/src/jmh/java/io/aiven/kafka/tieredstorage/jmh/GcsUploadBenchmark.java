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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Stream;

import io.aiven.kafka.tieredstorage.security.AesEncryptionProvider;
import io.aiven.kafka.tieredstorage.security.DataKeyAndAAD;
import io.aiven.kafka.tieredstorage.storage.ObjectKey;
import io.aiven.kafka.tieredstorage.storage.StorageBackendException;
import io.aiven.kafka.tieredstorage.storage.gcs.GcsStorage;
import io.aiven.kafka.tieredstorage.transform.BaseTransformChunkEnumeration;
import io.aiven.kafka.tieredstorage.transform.EncryptionChunkEnumeration;
import io.aiven.kafka.tieredstorage.transform.TransformChunkEnumeration;
import io.aiven.kafka.tieredstorage.transform.TransformFinisher;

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
 * Uploads one segment object with GcsStorage, built the way RemoteStorageManager builds it.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(3)
@Warmup(iterations = 3, time = 10)
@Measurement(iterations = 5, time = 30)
public class GcsUploadBenchmark {

    private static final String MARKER = "jmh-benchmark-data";

    private static final int GCS_CHUNK_SIZE = 8 * 1024 * 1024;

    private static final int CHUNK_SIZE = 4 * 1024 * 1024;

    private static final LongAdder OPS = new LongAdder();

    @Param({"manifest", "indexes", "log"})
    public String object;

    @Param({"1mb", "16mb", "256mb", "1gb"})
    public String segmentSize;

    @Param({"true", "false"})
    public boolean encryption;

    private Storage storage;

    private String bucket;

    private String trialPath;

    private Path dir;

    private int segmentBytes;

    private byte[] manifest;

    private byte[] leaderEpoch;

    private GcsStorage gcs;

    private AesEncryptionProvider aes;

    @Setup(Level.Trial)
    public void setUp() throws IOException {
        bucket = System.getProperty("bench.gcs.bucket", "");
        if (bucket.isEmpty()) {
            throw new IllegalStateException("Set the bucket with -PgcsBucketName=<bucket>");
        }
        storage = openBucket();
        trialPath = claimTrialPath();
        dir = Files.createTempDirectory("jmh-segment");
        segmentBytes = parseSize(segmentSize);
        writeSegment();
        gcs = new GcsStorage();
        gcs.configure(gcsConfig());
        aes = new AesEncryptionProvider();
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        gcs.close();
        deleteTrial();
        try (final Stream<Path> files = Files.list(dir)) {
            files.forEach(file -> file.toFile().delete());
        }
        Files.delete(dir);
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
    public long upload(final Names names) throws IOException, StorageBackendException {
        final String name = trialPath + "/" + names.next();
        final ObjectKey key = () -> name;
        final DataKeyAndAAD dataKey = encryption ? aes.createDataKeyAndAAD() : null;
        final long uploaded;
        if ("log".equals(object)) {
            uploaded = uploadLog(key, dataKey);
        } else {
            final InputStream stream = "manifest".equals(object)
                ? new ByteArrayInputStream(manifest)
                : indexes(dataKey);
            try (final InputStream in = stream) {
                uploaded = gcs.upload(in, key);
            }
        }
        OPS.increment();
        return uploaded;
    }

    // The same streams as RemoteStorageManager.uploadSegmentLog.
    private long uploadLog(final ObjectKey key, final DataKeyAndAAD dataKey)
        throws IOException, StorageBackendException {
        final Path log = dir.resolve("segment.log");
        try (final InputStream file = Files.newInputStream(log)) {
            TransformChunkEnumeration chunks = new BaseTransformChunkEnumeration(file, CHUNK_SIZE);
            if (dataKey != null) {
                chunks = new EncryptionChunkEnumeration(chunks, () -> aes.encryptionCipher(dataKey));
            }
            final TransformFinisher finisher = TransformFinisher.newBuilder(chunks, segmentBytes)
                .withOriginalFilePath(log)
                .build();
            try (final InputStream in = finisher.toInputStream()) {
                return gcs.upload(in, key);
            }
        }
    }

    // The same streams as RemoteStorageManager.uploadIndexes, without a transaction index.
    private InputStream indexes(final DataKeyAndAAD dataKey) throws IOException {
        final List<InputStream> indexes = new ArrayList<>();
        for (final String name : List.of("segment.index", "segment.timeindex", "segment.snapshot")) {
            final Path index = dir.resolve(name);
            try (final InputStream in = Files.newInputStream(index)) {
                indexes.add(transformIndex(in, (int) Files.size(index), dataKey));
            }
        }
        indexes.add(transformIndex(new ByteArrayInputStream(leaderEpoch), leaderEpoch.length, dataKey));
        return new SequenceInputStream(Collections.enumeration(indexes));
    }

    private InputStream transformIndex(final InputStream index, final int size, final DataKeyAndAAD dataKey) {
        TransformChunkEnumeration chunks = new BaseTransformChunkEnumeration(index, size);
        if (dataKey != null) {
            chunks = new EncryptionChunkEnumeration(chunks, () -> aes.encryptionCipher(dataKey));
        }
        return TransformFinisher.newBuilder(chunks, size).withChunkingDisabled().build().nextElement();
    }

    // Random bytes are fine, compression is off by default, so the plugin never parses batches.
    private void writeSegment() throws IOException {
        final Random random = new Random(segmentBytes);
        writeRandom(dir.resolve("segment.log"), segmentBytes, random);
        // Kafka writes one 8 B offset entry and one 12 B time entry per 4 KiB of log.
        writeRandom(dir.resolve("segment.index"), segmentBytes / 4096 * 8, random);
        writeRandom(dir.resolve("segment.timeindex"), segmentBytes / 4096 * 12, random);
        writeRandom(dir.resolve("segment.snapshot"), 1024, random);
        leaderEpoch = new byte[64];
        random.nextBytes(leaderEpoch);
        // A manifest of a segment with a fixed size chunk index is about 2 KiB of JSON.
        manifest = new byte[2048];
        random.nextBytes(manifest);
    }

    private static void writeRandom(final Path path, final int size, final Random random) throws IOException {
        final byte[] block = new byte[64 * 1024];
        try (final OutputStream out = Files.newOutputStream(path)) {
            for (int written = 0; written < size; written += block.length) {
                random.nextBytes(block);
                out.write(block, 0, Math.min(block.length, size - written));
            }
        }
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

    private static int parseSize(final String size) {
        final String value = size.toLowerCase(Locale.ROOT);
        final int number = Integer.parseInt(value.replaceAll("[a-z]+$", ""));
        return switch (value.replaceAll("^[0-9]+", "")) {
            case "kb" -> number << 10;
            case "mb" -> number << 20;
            case "gb" -> number << 30;
            default -> number;
        };
    }

    /**
     * GCS allows about one write per second to the same object name, so each thread rotates through 16 names.
     */
    @State(Scope.Thread)
    public static class Names {

        private static final AtomicInteger THREADS = new AtomicInteger();

        private final String prefix = "blob-" + THREADS.getAndIncrement() + "-";

        private int count;

        String next() {
            return prefix + count++ % 16;
        }
    }
}
