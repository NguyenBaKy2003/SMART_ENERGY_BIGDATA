from pathlib import Path
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark


HDFS_URI = "hdfs://localhost:9000"

OUTPUT = (
    HDFS_URI
    + "/smart_energy/tests/spark_parquet"
)

EVIDENCE = ROOT / "06_tests" / "evidence" / "M14"

EVIDENCE.mkdir(
    parents=True,
    exist_ok=True
)

spark = create_spark("M14_HDFS_INTEGRATION")

try:

    hadoop_conf = (
        spark.sparkContext
        ._jsc
        .hadoopConfiguration()
    )

    hadoop_conf.set(
        "dfs.client.use.datanode.hostname",
        "true"
    )

    # 01. Create sample data

    expected = [
        (1, "METER_00001", 100.0),
        (2, "METER_00001", 102.0),
        (3, "METER_00002", 200.0)
    ]

    df = spark.createDataFrame(
        expected,
        ["event_id", "meter_id", "kwh_total"]
    )

    print("===== SOURCE DATA =====")

    df.show()

    # 02. Write directly to HDFS

    (
        df.write
        .mode("overwrite")
        .parquet(OUTPUT)
    )

    print("M14_HDFS_WRITE_PASS")

    # 03. Read data back from HDFS

    actual_df = spark.read.parquet(OUTPUT)

    print("===== HDFS READBACK =====")

    actual_df.show()

    # 04. Validate actual records

    actual = [
        (
            row.event_id,
            row.meter_id,
            row.kwh_total
        )
        for row in actual_df.orderBy(
            "event_id"
        ).collect()
    ]

    assert actual == expected, (
        f"Readback mismatch: {actual}"
    )

    assert actual_df.count() == 3

    print("M14_HDFS_READ_PASS")

    # 05. Verify filesystem type

    jvm = spark.sparkContext._jvm

    path = jvm.org.apache.hadoop.fs.Path(
        OUTPUT
    )

    fs = path.getFileSystem(hadoop_conf)

    scheme = str(fs.getUri().getScheme())

    assert scheme == "hdfs"

    print(f"Filesystem scheme: {scheme}")

    # 06. Export evidence

    summary = {
        "module": "M14",
        "hdfs_uri": HDFS_URI,
        "output": OUTPUT,
        "filesystem": scheme,
        "spark_version": spark.version,
        "source_rows": len(expected),
        "readback_rows": len(actual),
        "data_reconciliation": "PASS",
        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "status": "PASS"
    }

    evidence_file = (
        EVIDENCE
        / "spark_hdfs_integration.json"
    )

    evidence_file.write_text(
        json.dumps(
            summary,
            indent=2,
            ensure_ascii=False
        ),
        encoding="utf-8"
    )

    print(
        json.dumps(
            summary,
            indent=2
        )
    )

    print("M14_08_SPARK_HDFS_INTEGRATION_PASS")

finally:

    spark.stop()
    