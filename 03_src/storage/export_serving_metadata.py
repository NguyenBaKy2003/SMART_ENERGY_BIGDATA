import hashlib
import json
import sys

from pathlib import Path
from tempfile import TemporaryDirectory


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


PROFILE = "LARGE"

EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"


def sha256(path):

    digest = hashlib.sha256()

    with Path(path).open("rb") as file:

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def main():

    paths = StoragePaths("HDFS")

    target = paths.serving_root / PROFILE

    serving_manifest = json.loads(

        (
            target
            / "manifests"
            / "serving_manifest.json"
        ).read_text(encoding="utf-8-sig")

    )

    if serving_manifest["status"] != "PASS":
        raise RuntimeError("Serving snapshot is not accepted")

    spark = create_spark(
        "M15_SERVING_METADATA"
    )

    try:

        fs = StorageFileSystem(spark)

        inventory = [

            (
                paths.dataset(
                    PROFILE, "reference", "tariff.csv"
                ),
                target / "reference" / "tariff.csv"
            ),

            (
                paths.dataset(
                    PROFILE, "reference", "meter.csv"
                ),
                target / "reference" / "meter.csv"
            ),

            (
                paths.dataset(
                    PROFILE,
                    "manifests",
                    "generator_manifest.json"
                ),
                target
                / "manifests"
                / "generator_manifest.json"
            )

        ]

        for module in [
            "bronze",
            "quality",
            "consumption"
        ]:

            evidence_path = (
                EVIDENCE
                / f"{module}_hdfs_{PROFILE}.json"
            )

            manifest = json.loads(
                evidence_path.read_text(
                    encoding="utf-8-sig"
                )
            )

            if manifest["status"] != "PASS":
                raise RuntimeError(
                    f"Upstream not accepted: {module}"
                )

            inventory.append((

                manifest["hdfs_manifest_path"],

                target
                / "manifests"
                / f"{module}_manifest.json"

            ))

        results = []

        for source, destination in inventory:

            with TemporaryDirectory() as folder:

                temporary = (
                    Path(folder) / destination.name
                )

                fs.copy_to_local(
                    source,
                    temporary
                )

                if destination.exists():

                    if sha256(destination) != sha256(
                        temporary
                    ):

                        raise IOError(
                            f"Existing file mismatch: "
                            f"{destination}"
                        )

                else:

                    fs.copy_to_local(
                        source,
                        destination
                    )

                if sha256(destination) != sha256(
                    temporary
                ):

                    raise IOError(
                        f"Checksum mismatch: {destination}"
                    )

            results.append({
                "source": source,
                "target": str(destination),
                "sha256": sha256(destination),
                "status": "PASS"
            })

            print(
                f"[PASS] {destination.name}"
            )

        result = {
            "module": "M15.12",
            "profile": PROFILE,
            "serving_run_id": serving_manifest["run_id"],
            "files": results,
            "verified_files": len(results),
            "status": "PASS"
        }

        (
            EVIDENCE
            / "serving_metadata_LARGE.json"
        ).write_text(

            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            ),

            encoding="utf-8"

        )

        print("M15_12_SERVING_METADATA_PASS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()