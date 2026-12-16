"""Charts of one run: humongous.txt from jmhHumongous and alloc/*.collapsed from jfr-converter --alloc --total.

Usage: python3 charts.py <run dir>. Writes <run dir>/charts/humongous.png and alloc-sources.png.
"""

import pathlib
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ORDER = ["GcsFetch", "GcsUpload", "SegmentCopy", "SegmentFetch"]
OBJECTS = ["manifest", "index", "indexes", "chunk", "log"]
SOURCES = {
    "GCS SDK upload buffers": "#d62728",
    "GCS SDK read buffers": "#ff7f0e",
    "plugin chunk arrays": "#1f77b4",
    "other": "#bbbbbb",
}


def parse_params(text):
    return dict(pair.split("=", 1) for pair in text.split(",") if pair and not pair.startswith("threads="))


def label(benchmark, params):
    name = benchmark.split(".")[0].replace("Benchmark", "")
    words = []
    for key, value in params.items():
        if key == "encryption":
            words.append("encrypted" if value == "true" else "plain")
        elif key == "rateLimit":
            words.append(f"limit {value}")
        elif key == "fetchSize":
            words.append(f"read {value}")
        elif key == "segmentSize":
            words.append(f"segment {value}")
        else:
            words.append(value)
    return f"{name} {' '.join(words)}"


def sort_key(row):
    name = row["benchmark"].split(".")[0].replace("Benchmark", "")
    params = row["params"]
    obj = params.get("object", "")
    return (
        ORDER.index(name) if name in ORDER else len(ORDER),
        OBJECTS.index(obj) if obj in OBJECTS else -1,
        params.get("encryption", "") != "true",
        params.get("rateLimit", ""),
    )


def read_humongous(run):
    lines = (run / "humongous.txt").read_text().splitlines()
    rows = []
    for line in lines[1:]:
        fields = line.split()
        if len(fields) != 9:
            continue
        rows.append({
            "benchmark": fields[0],
            "params": parse_params(fields[1]),
            "threads": fields[1].rsplit("threads=", 1)[-1],
            "ops": int(fields[2]),
            "humongous": float(fields[3]),
            "humongous_mib": float(fields[4]),
            "pauses": float(fields[5]),
            "ms": float(fields[6]),
            "alloc_mib": float(fields[7]) / (1 << 20),
            "region": fields[8],
        })
    return sorted(rows, key=sort_key)


def source(frames):
    for frame in reversed(frames):
        if frame.startswith("io/aiven/kafka/tieredstorage/") and "/jmh/" not in frame:
            return "plugin chunk arrays" if "/transform/" in frame else "other"
        if frame.startswith("com/google/cloud/storage/"):
            upload = any("uploadHelper" in f or "WriteChannel" in f or "WritableByteChannel" in f for f in frames)
            return "GCS SDK upload buffers" if upload else "GCS SDK read buffers"
    return "other"


def read_sources(path):
    totals = dict.fromkeys(SOURCES, 0)
    for line in path.read_text().splitlines():
        stack, _, weight = line.rpartition(" ")
        totals[source(stack.split(";"))] += int(weight)
    whole = sum(totals.values()) or 1
    return {name: value / whole for name, value in totals.items()}


def alloc_file(run, row):
    for path in (run / "alloc").glob(row["benchmark"] + "-*.collapsed"):
        words = path.stem.split("-", 1)[1].split("-")
        if dict(zip(words[::2], words[1::2])) == row["params"]:
            return path
    return None


def title(run, rows):
    regions = sorted({row["region"] for row in rows})
    threads = sorted({row["threads"] for row in rows})
    return f"{run.name}: G1 region {', '.join(regions)}, threads {', '.join(threads)}"


def humongous_chart(run, rows, out):
    labels = [label(row["benchmark"], row["params"]) for row in rows]
    y = range(len(rows))
    fig, axes = plt.subplots(1, 3, figsize=(17, 0.45 * len(rows) + 2), sharey=True)

    axes[0].barh(y, [row["humongous"] for row in rows], color="#d62728")
    axes[0].set_title("humongous objects per op")

    height = 0.4
    axes[1].barh([i - height / 2 for i in y], [row["humongous_mib"] for row in rows], height,
                 color="#d62728", label="humongous regions")
    axes[1].barh([i + height / 2 for i in y], [row["alloc_mib"] for row in rows], height,
                 color="#888888", label="all allocations")
    axes[1].set_title("MiB per op")
    axes[1].legend(loc="lower right")

    axes[2].barh(y, [row["ms"] for row in rows], color="#1f77b4")
    axes[2].set_title("ms per op")

    for axis in axes:
        for bar in axis.containers:
            axis.bar_label(bar, fmt="%.1f", padding=2, fontsize=8)
        axis.margins(x=0.18)
        axis.grid(axis="x", alpha=0.3)
    axes[0].set_yticks(list(y), labels)
    axes[0].invert_yaxis()
    fig.suptitle(title(run, rows))
    fig.tight_layout()
    fig.savefig(out / "humongous.png", dpi=130)
    plt.close(fig)


def sources_chart(run, rows, out):
    rows = [row for row in rows if alloc_file(run, row)]
    if not rows:
        return
    shares = [read_sources(alloc_file(run, row)) for row in rows]
    labels = [label(row["benchmark"], row["params"]) for row in rows]
    fig, axis = plt.subplots(figsize=(12, 0.45 * len(rows) + 2))
    left = [0.0] * len(rows)
    for name, color in SOURCES.items():
        values = [100 * share[name] for share in shares]
        bars = axis.barh(range(len(rows)), values, left=left, color=color, label=name)
        axis.bar_label(bars, labels=[f"{v:.0f}%" if v >= 6 else "" for v in values], label_type="center",
                       fontsize=8, color="white")
        left = [a + b for a, b in zip(left, values)]
    axis.set_yticks(range(len(rows)), labels)
    axis.invert_yaxis()
    axis.set_xlim(0, 100)
    axis.set_xlabel("share of allocated bytes, async-profiler alloc samples")
    axis.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=len(SOURCES))
    axis.set_title(title(run, rows))
    fig.tight_layout()
    fig.savefig(out / "alloc-sources.png", dpi=130)
    plt.close(fig)


def main():
    run = pathlib.Path(sys.argv[1])
    rows = read_humongous(run)
    out = run / "charts"
    out.mkdir(exist_ok=True)
    humongous_chart(run, rows, out)
    sources_chart(run, rows, out)
    print(f"Wrote {out}")


if __name__ == "__main__":
    main()
