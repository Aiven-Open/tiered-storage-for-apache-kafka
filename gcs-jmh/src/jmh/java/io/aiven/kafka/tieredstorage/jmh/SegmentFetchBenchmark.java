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
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Stream;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.server.log.remote.storage.LogSegmentData;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentId;
import org.apache.kafka.server.log.remote.storage.RemoteLogSegmentMetadata;
import org.apache.kafka.server.log.remote.storage.RemoteStorageException;

import io.aiven.kafka.tieredstorage.RemoteStorageManager;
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
 * Reads a byte range of a remote segment with RemoteStorageManager, without a chunk cache.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(3)
@Warmup(iterations = 3, time = 10)
@Measurement(iterations = 5, time = 30)
public class SegmentFetchBenchmark {

    private static final String MARKER = "jmh-benchmark-data";

    private static final int GCS_CHUNK_SIZE = 8 * 1024 * 1024;

    private static final int CHUNK_SIZE = 4 * 1024 * 1024;

    private static final TopicIdPartition PARTITION =
        new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("jmh", 0));

    private static final LongAdder OPS = new LongAdder();

    @Param({"4kb", "1mb", "16mb"})
    public String fetchSize;

    @Param({"256mb"})
    public String segmentSize;

    private Storage storage;

    private String bucket;

    private String trialPath;

    private Path dir;

    private int segmentBytes;

    private int fetchBytes;

    private byte[] leaderEpoch;

    private RemoteStorageManager rsm;

    private RemoteLogSegmentMetadata metadata;

    @Setup(Level.Trial)
    public void setUp() throws IOException, NoSuchAlgorithmException, RemoteStorageException {
        bucket = System.getProperty("bench.gcs.bucket", "");
        if (bucket.isEmpty()) {
            throw new IllegalStateException("Set the bucket with -PgcsBucketName=<bucket>");
        }
        storage = openBucket();
        trialPath = claimTrialPath();
        dir = Files.createTempDirectory("jmh-segment");
        segmentBytes = parseSize(segmentSize);
        fetchBytes = parseSize(fetchSize);
        writeSegment();
        rsm = new RemoteStorageManager();
        rsm.configure(rsmConfig());
        metadata = new RemoteLogSegmentMetadata(new RemoteLogSegmentId(PARTITION, Uuid.randomUuid()),
            0, 1000, -1, 0, System.currentTimeMillis(), segmentBytes, Map.of(0, 0L));
        rsm.copyLogSegmentData(metadata, new LogSegmentData(dir.resolve("segment.log"),
            dir.resolve("segment.index"), dir.resolve("segment.timeindex"), Optional.empty(),
            dir.resolve("segment.snapshot"), ByteBuffer.wrap(leaderEpoch)));
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        rsm.close();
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
    public long fetch() throws IOException, RemoteStorageException {
        final int position = ThreadLocalRandom.current().nextInt(segmentBytes - fetchBytes + 1);
        final long read;
        try (final InputStream in = rsm.fetchLogSegment(metadata, position, position + fetchBytes - 1)) {
            read = in.transferTo(OutputStream.nullOutputStream());
        }
        if (read != fetchBytes) {
            throw new IllegalStateException("Read " + read + " bytes instead of " + fetchBytes);
        }
        OPS.increment();
        return read;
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

    private Map<String, Object> rsmConfig() throws IOException, NoSuchAlgorithmException {
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        final KeyPair keyPair = generator.generateKeyPair();
        final Map<String, Object> config = new HashMap<>();
        config.put("storage.backend.class", GcsStorage.class.getName());
        config.put("storage.gcs.bucket.name", bucket);
        final String credentials = System.getProperty("bench.gcs.credentials", "");
        if (credentials.isEmpty()) {
            config.put("storage.gcs.credentials.default", "true");
        } else {
            config.put("storage.gcs.credentials.path", credentials);
        }
        config.put("storage.gcs.resumable.upload.chunk.size", Integer.toString(GCS_CHUNK_SIZE));
        config.put("chunk.size", Integer.toString(CHUNK_SIZE));
        config.put("key.prefix", trialPath + "/");
        config.put("encryption.enabled", "true");
        config.put("encryption.key.pair.id", "jmh");
        config.put("encryption.key.pairs", "jmh");
        config.put("encryption.key.pairs.jmh.public.key.file",
            writePem("public.pem", "PUBLIC KEY", keyPair.getPublic().getEncoded()));
        config.put("encryption.key.pairs.jmh.private.key.file",
            writePem("private.pem", "PRIVATE KEY", keyPair.getPrivate().getEncoded()));
        return config;
    }

    private String writePem(final String name, final String type, final byte[] key) throws IOException {
        final Path path = dir.resolve(name);
        Files.writeString(path, "-----BEGIN " + type + "-----\n"
            + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(key)
            + "\n-----END " + type + "-----\n");
        return path.toString();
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
}
