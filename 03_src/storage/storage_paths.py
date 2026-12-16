from pathlib import Path
import re

from storage.storage_config import (
    PROJECT_ROOT,
    load_storage_config
)


def validate_component(value):
    value = str(value)

    if not re.fullmatch(
        r"[A-Za-z0-9_.-]+",
        value
    ):
        raise ValueError(
            f"Invalid path component: {value}"
        )

    if value in {".", ".."}:
        raise ValueError(
            "Relative traversal is not allowed"
        )

    return value


class StoragePaths:

    def __init__(self, mode=None):
        self.config = load_storage_config()

        self.mode = (
            mode or self.config["mode"]
        ).upper()

        if self.mode not in {"LOCAL", "HDFS"}:
            raise ValueError(
                f"Unsupported mode: {self.mode}"
            )

        self.local_root = (
            PROJECT_ROOT
            / self.config["local"]["root"]
        ).resolve()

        self.serving_root = (
            PROJECT_ROOT
            / self.config["serving"]["root"]
        ).resolve()

        self.hdfs_uri = (
            self.config["hdfs"]["uri"]
            .rstrip("/")
        )

        self.hdfs_root = (
            self.config["hdfs"]["root"]
            .strip("/")
        )

    def dataset(
        self,
        profile,
        layer,
        *parts
    ):
        profile = validate_component(
            profile.upper()
        )

        if layer not in self.config["layers"]:
            raise ValueError(
                f"Unknown storage layer: {layer}"
            )

        layer_name = validate_component(
            self.config["layers"][layer]
        )

        parts = [
            validate_component(part)
            for part in parts
        ]

        if self.mode == "LOCAL":
            path = (
                self.local_root
                / profile
                / layer_name
            )

            return str(
                path.joinpath(*parts)
            )

        segments = [
            self.hdfs_root,
            layer_name,
            profile,
            *parts
        ]

        return (
            self.hdfs_uri
            + "/"
            + "/".join(segments)
        )

    def spark_path(
        self,
        profile,
        layer,
        *parts
    ):
        path = self.dataset(
            profile,
            layer,
            *parts
        )

        if self.mode == "LOCAL":
            return Path(path).as_uri()

        return path

    def serving(
        self,
        profile,
        layer,
        *parts
    ):
        profile = validate_component(
            profile.upper()
        )

        if layer not in {"gold", "manifests"}:
            raise ValueError(
                f"Unsupported serving layer: {layer}"
            )

        parts = [
            validate_component(part)
            for part in parts
        ]

        return str(
            (
                self.serving_root
                / profile
                / layer
            ).joinpath(*parts)
        )

    def local_path(
        self,
        profile,
        layer,
        *parts
    ):
        return StoragePaths(
            mode="LOCAL"
        ).dataset(
            profile,
            layer,
            *parts
        )