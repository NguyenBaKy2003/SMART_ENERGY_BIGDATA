import csv
import json
from pathlib import Path

import pyarrow.parquet as pq
import pyarrow.dataset as ds


ROOT = Path(__file__).resolve().parents[2]

DATA = ROOT / "04_data" / "LARGE"

OUTPUT = ROOT / "01_docs" / "data_dictionary"

OUTPUT.mkdir(parents=True, exist_ok=True)


datasets = {
    "raw_reading": DATA / "raw" / "reading.parquet",

    "ground_truth": (
        DATA / "ground_truth" / "anomaly.parquet"
    ),

    "bronze_reading": DATA / "bronze" / "reading",

    "silver_quality": DATA / "silver" / "quality",

    "silver_consumption": (
        DATA / "silver" / "consumption"
    ),

    "silver_cost": DATA / "silver" / "cost",

    "silver_anomaly": DATA / "silver" / "anomaly",

    "quarantine_reading": (
        DATA / "quarantine" / "reading"
    )
}


for folder in sorted((DATA / "gold").iterdir()):

    if folder.is_dir():

        datasets[folder.name] = folder


records = []
inventory = []


for name, path in datasets.items():

    if not path.exists():

        raise FileNotFoundError(path)

    if path.is_file():

        schema = pq.read_schema(path)

        files = [path]

        row_count = pq.ParquetFile(
            path
        ).metadata.num_rows

    else:

        files = list(path.rglob("*.parquet"))

        if not files:
            raise RuntimeError(
                f"No Parquet files: {path}"
            )

        dataset = ds.dataset(
            str(path),
            format="parquet",
            partitioning="hive"
        )

        schema = dataset.schema

        row_count = sum(
            pq.ParquetFile(file).metadata.num_rows
            for file in files
        )

    for position, field in enumerate(schema, 1):

        records.append({
            "dataset": name,
            "ordinal": position,
            "column_name": field.name,
            "data_type": str(field.type),
            "nullable": field.nullable
        })

    inventory.append({
        "dataset": name,
        "rows": row_count,
        "columns": len(schema),
        "parquet_files": len(files),
        "size_mib": round(
            sum(f.stat().st_size for f in files)
            / 1024**2,
            4
        )
    })

    print(
        f"[PASS] {name}: "
        f"{row_count:,} rows, "
        f"{len(schema)} columns"
    )


def export_csv(filename, rows):

    with open(
        OUTPUT / filename,
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0].keys())
        )

        writer.writeheader()
        writer.writerows(rows)


export_csv("physical_data_dictionary.csv", records)

export_csv("dataset_inventory.csv", inventory)


summary = {
    "profile": "LARGE",
    "datasets": len(inventory),
    "total_schema_fields": len(records),
    "inventory": inventory
}


(OUTPUT / "schema_summary.json").write_text(
    json.dumps(summary, indent=4),
    encoding="utf-8"
)

assert len(inventory) == 21

print("\n===== DATA DICTIONARY SUMMARY =====")
print("Datasets:", len(inventory))
print("Schema fields:", len(records))
print("M13_04_DATA_DICTIONARY_PASS")