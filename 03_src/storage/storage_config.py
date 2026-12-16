from pathlib import Path
from urllib.parse import urlparse
import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[2]

CONFIG_FILE = (
    PROJECT_ROOT
    / "02_config"
    / "storage"
    / "storage.yaml"
)


def load_storage_config():
    if not CONFIG_FILE.is_file():
        raise FileNotFoundError(
            f"Storage config not found: {CONFIG_FILE}"
        )

    with CONFIG_FILE.open(
        "r",
        encoding="utf-8-sig"
    ) as file:
        config = yaml.safe_load(file)["storage"]

    mode = str(config["mode"]).upper()

    if mode not in {"LOCAL", "HDFS"}:
        raise ValueError(
            f"Unsupported storage mode: {mode}"
        )

    config["mode"] = mode

    hdfs = config["hdfs"]

    parsed = urlparse(hdfs["uri"])

    if (
        parsed.scheme != "hdfs"
        or not parsed.hostname
        or not parsed.port
        or parsed.path not in {"", "/"}
    ):
        raise ValueError("Invalid HDFS URI")

    if not hdfs["root"].startswith("/"):
        raise ValueError(
            "HDFS root must be an absolute path"
        )

    if hdfs["replication"] != 1:
        raise ValueError(
            "Single-node HDFS requires replication=1"
        )

    required_layers = {
        "raw",
        "reference",
        "bronze",
        "silver",
        "gold",
        "quarantine",
        "ground_truth",
        "streaming",
        "benchmarks",
        "manifests"
    }

    missing = required_layers - set(
        config["layers"]
    )

    if missing:
        raise ValueError(
            f"Missing storage layers: {missing}"
        )

    if not config["safety"]["preserve_local_data"]:
        raise ValueError(
            "Local data preservation must be enabled"
        )

    return config