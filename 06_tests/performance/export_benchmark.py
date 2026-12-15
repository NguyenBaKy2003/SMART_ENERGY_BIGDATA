import json
import csv

from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]

DATA = ROOT / "04_data" / "LARGE"

OUTPUT = (
    ROOT
    / "06_tests"
    / "evidence"
    / "final"
)

OUTPUT.mkdir(parents=True, exist_ok=True)


modules = [
    ("M03", "Synthetic Data Generator",
     "manifest.json", "raw_rows"),

    ("M04", "Bronze Ingestion",
     "bronze/manifest.json", "source_rows"),

    ("M05", "Data Quality",
     "silver/quality_manifest.json", "source_rows"),

    ("M06", "Consumption Engine",
     "silver/consumption_manifest.json", "rows"),

    ("M07", "Business Aggregation",
     "gold/aggregation_manifest.json", "source_rows"),

    ("M08", "Tariff and Cost",
     "gold/cost_manifest.json", "source_rows"),

    ("M09", "Anomaly Detection",
     "gold/anomaly_manifest.json", "source_rows"),

    ("M10", "Event Replay",
     "streaming/LIVE_001/replay_manifest.json",
     "published_events")
]


records = []

for module, name, relative_path, row_key in modules:

    path = DATA / relative_path

    manifest = json.loads(
        path.read_text(encoding="utf-8-sig")
    )

    duration = manifest.get(
        "duration_seconds",
        manifest.get("generation_seconds")
    )

    rows = manifest.get(row_key)

    assert duration is not None and duration > 0
    assert rows is not None

    records.append({
        "module": module,
        "name": name,
        "profile": "LARGE",
        "rows": rows,
        "duration_seconds": duration,
        "rows_per_second": round(rows / duration, 2),
        "status": manifest.get(
            "status",
            "VALIDATED_SEPARATELY"
        )
    })


with open(
    OUTPUT / "performance_benchmark.csv",
    "w",
    newline="",
    encoding="utf-8-sig"
) as file:

    writer = csv.DictWriter(
        file,
        fieldnames=list(records[0].keys())
    )

    writer.writeheader()
    writer.writerows(records)


total_batch_seconds = sum(
    row["duration_seconds"]
    for row in records
    if row["module"] in {
        "M04", "M05", "M06",
        "M07", "M08", "M09"
    }
)

summary = {
    "profile": "LARGE",
    "total_batch_seconds": round(
        total_batch_seconds, 3
    ),
    "modules": records
}

(OUTPUT / "performance_summary.json").write_text(
    json.dumps(summary, indent=4),
    encoding="utf-8"
)

print(json.dumps(summary, indent=4))

print("M13_02_BENCHMARK_EXPORT_PASS")