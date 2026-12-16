# gcs-jmh

JMH benchmarks that count G1 humongous allocations of the plugin on a real GCS bucket, with the aiven-core settings:
8 MiB resumable upload chunks, 4 MiB segment chunks, encryption on, and a broker's G1 flags.

| Benchmark | What it measures |
|---|---|
| `SegmentCopyBenchmark.copySegment` | `RemoteStorageManager.copyLogSegmentData`: log, indexes and manifest, with and without the upload rate limit |
| `GcsUploadBenchmark.upload` | one `GcsStorage.upload` of the manifest, the indexes or the log, built the way the plugin builds them |
| `SegmentFetchBenchmark.fetch` | `RemoteStorageManager.fetchLogSegment` of 4 KiB, 1 MiB or 16 MiB from a 256 MiB segment, no chunk cache |
| `GcsFetchBenchmark.fetch` | one `GcsStorage.fetch` of a 2 KiB manifest, a 256 KiB index range or a 4 MiB encrypted chunk |

| Parameter | Values | Switch |
|---|---|---|
| `segmentSize` | 1mb, 16mb, 256mb, 1gb | `-PjmhSegmentSize` |
| `object` | manifest, indexes, log (upload); manifest, index, chunk (fetch) | `-PjmhObject` |
| `encryption` | true, false | `-PjmhEncryption` |
| `rateLimit` | off, aiven (20 MiB/s per CPU) | `-PjmhRateLimit` |
| `fetchSize` | 4kb, 1mb, 16mb | `-PjmhFetchSize` |

Each combination takes about 3 minutes: 3 forks of 3 × 10 s warmup and 5 × 30 s measurement. `-PjmhShort` runs one
fork of 1 s warmup and 5 s measurement.

## G1 heap

The JVM gets `-Xms` = `-Xmx` = `-PjmhHeap` (default 4g), `-XX:MaxGCPauseMillis=20` and
`-XX:InitiatingHeapOccupancyPercent=35`, as a broker does. G1 picks the region size from the heap, and an array of
half a region or more is humongous.

| Heap | G1 region | Humongous from |
|---|---|---|
| 1g, 2g | 1m | 512 KiB |
| 4g | 2m | 1 MiB |
| 8g | 4m | 2 MiB |
| 16g | 8m | 4 MiB |

One heap per run. The results file is `results-heap-<heap>-threads-<threads>.json`.

## Humongous counts

Each fork writes two GC logs: `gc/gc-<pid>.log` with pauses and allocation stats, and `gc/region-<pid>.log` with
`gc+region=trace`. The region log has one `ALLOC(HUMS)` line per humongous object and one `ALLOC(HUMC)` line per
extra region it takes. The benchmarks write measurement iteration start and end times to `metrics/trials.log`.

```bash
./gradlew :gcs-jmh:jmhHumongous
```

writes `humongous.txt` into every local and fetched run:

| Column | Meaning |
|---|---|
| `humongous/op` | humongous objects per operation |
| `humongous MiB/op` | regions those objects take, in MiB |
| `pauses/min` | GC pauses with the cause `G1 Humongous Allocation` |
| `ms/op`, `alloc B/op` | JMH score and `gc.alloc.rate.norm` |
| `region` | G1 region size from the GC log |

Only measurement iterations count. Warmup and setup don't.

## Local run

Credentials come from `gcloud auth application-default login` or `-PgcsCredentialsPath=/path/to/key.json`.

```bash
./gradlew :gcs-jmh:jmh -PjmhInclude=GcsUploadBenchmark -PjmhObject=manifest -PjmhSegmentSize=1mb \
    -PjmhEncryption=true -PjmhHeap=2g -PjmhShort \
    -PgcsBucketName=$BUCKET -PgcsBasePath=jmh-kafka -PgcsCredentialsPath=$KEY
./gradlew :gcs-jmh:jmhHumongous
```

The run is in `build/jmh-local/<yyyyMMdd-HHmmss>/`. Each trial writes under
`<gcsBasePath>/<yyyyMMdd-HHmmss>-<id>/` and deletes it at the end. The first trial puts a `jmh-benchmark-data`
marker in `gcsBasePath`, and a trial refuses a `gcsBasePath` that has data but no marker.

## GCP runner

`jmhRunnerCreate` creates a GCE machine that only this machine can reach over SSH. `jmhRemote` runs the benchmarks
there as the systemd unit `aiven-jmh-<run id>`, which keeps going after SSH disconnects. It refuses to start while
another run is active.

### Environment

The build needs Java 21. `KEY` must be a service account key that can write to the bucket. `aiven_jmh_env` takes both
from an Aiven test node and exports `BUCKET`, `GCS_BUCKET`, `KEY`, `GCP_PROJECT` and `ZONE`.

```bash
sdk use java 21.0.13.1+2-tem
gcloud auth login
aiven_jmh_env <node id>
```

Without a test node, set them by hand:

```bash
export GCP_PROJECT=<project for the machine>
export BUCKET=<bucket>
export KEY=$HOME/.config/aiven-jmh/gcs-credentials.json
export ZONE=<zone in the bucket region>
```

### Machine

The default machine is `n2d-standard-8`: 8 CPUs, 32 GB, enough for a 16 GB heap and a 1 GiB segment in `/tmp`.

```bash
./gradlew :gcs-jmh:jmhRunnerCreate -PgcpProject=$GCP_PROJECT -PrunnerZone=$ZONE
export RUNNER_HOST=<address>

RUNNER_SSH=(ssh -i ~/.config/aiven-jmh/runner-key -o IdentitiesOnly=yes \
    -o UserKnownHostsFile=$HOME/.config/aiven-jmh/known_hosts jmh@$RUNNER_HOST)
"${RUNNER_SSH[@]}" 'sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq rsync'

wait_idle() {
    "${RUNNER_SSH[@]}" 'while [ -n "$(systemctl list-units --no-legend --plain --state=active,activating "aiven-jmh-*.service")" ]; do sleep 30; done'
}
GCS=(-PgcsBucketName=$BUCKET -PgcsBasePath=jmh-kafka -PgcsCredentialsPath=$KEY)
```

### Run

A short run of every benchmark first:

```bash
./gradlew :gcs-jmh:jmhRemote -PrunnerHost=$RUNNER_HOST -PjmhShort -PjmhHeap=2g \
    -PjmhSegmentSize=16mb -PjmhFetchSize=1mb "${GCS[@]}"
wait_idle
```

Then each heap, with 1 thread and the broker's 10 copier threads for uploads, and 12 reader threads for fetches:

```bash
for heap in 1g 2g 4g 8g 16g; do
    for t in 1 10; do
        ./gradlew :gcs-jmh:jmhRemote -PrunnerHost=$RUNNER_HOST -PjmhHeap=$heap -PjmhThreads=$t \
            -PjmhInclude='SegmentCopyBenchmark|GcsUploadBenchmark' -PjmhSegmentSize=16mb,1gb -PjmhEncryption=true \
            "${GCS[@]}"
        wait_idle
    done
    for t in 1 12; do
        ./gradlew :gcs-jmh:jmhRemote -PrunnerHost=$RUNNER_HOST -PjmhHeap=$heap -PjmhThreads=$t \
            -PjmhInclude='SegmentFetchBenchmark|GcsFetchBenchmark' "${GCS[@]}"
        wait_idle
    done
done
```

Follow the latest run:

```bash
"${RUNNER_SSH[@]}" 'tail -f aiven-jmh/runs/$(ls -1 aiven-jmh/runs | tail -n 1)/jmh.log'
```

### Fetch and clean up

`jmhRemoteFetch` copies the latest run, or `-PrunnerRun`, and works while the run is still going.

```bash
for id in $("${RUNNER_SSH[@]}" 'ls -1 aiven-jmh/runs'); do
    ./gradlew :gcs-jmh:jmhRemoteFetch -PrunnerHost=$RUNNER_HOST -PrunnerRun=$id
done
./gradlew :gcs-jmh:jmhHumongous
./gradlew :gcs-jmh:jmhHeatmaps

./gradlew :gcs-jmh:jmhRemoteStop -PrunnerHost=$RUNNER_HOST
./gradlew :gcs-jmh:jmhCleanGcs "${GCS[@]}"
./gradlew :gcs-jmh:jmhRunnerDelete -PgcpProject=$GCP_PROJECT -PrunnerZone=$ZONE
```

### Switches

| Switch | Default |
|---|---|
| `-PgcpProject` | gcloud configuration |
| `-PrunnerName`, `-PrunnerZone` | `aiven-jmh-kafka-<user name>`, `europe-west1-c` |
| `-PrunnerMachineType` | `n2d-standard-8`. Arm `c4a-*` and `t2a-*` get the arm64 image |
| `-PrunnerSshSource` | this machine's public address, `/32` |
| `-PrunnerHost` | required |
| `-PrunnerUser`, `-PrunnerSshKey`, `-PrunnerPort` | `jmh`, `~/.config/aiven-jmh/runner-key`, `22` |
| `-PrunnerCpus`, `-PrunnerMemory` | unit `AllowedCPUs` and `MemoryMax`, for example `0-3` and `16G` |
| `-PrunnerRun` | latest run, for fetch and stop |

The runner downloads Java 21 to `~/aiven-jmh/jdk` on the first run. The fetched run is in
`build/jmh-remote/runs/<run id>/`:

| Path | Content |
|---|---|
| `results/`, `jmh.log`, `status` | JMH results, output and exit status |
| `humongous.txt` | `jmhHumongous` report |
| `gc/gc-<pid>.log`, `gc/region-<pid>.log` | GC logs, one pair per fork |
| `async/<benchmark>/jfr-cpu.jfr` | cpu, wall, alloc and lock samples |
| `metrics/system.txt` | kernel, CPU, memory, machine type, Java version, G1 flags of the benchmark heap |
| `metrics/trials.log` | iteration start and end times in epoch milliseconds, with parameters and operations |
| `metrics/*.log` | samples every second of `/proc` and the unit cgroup |
