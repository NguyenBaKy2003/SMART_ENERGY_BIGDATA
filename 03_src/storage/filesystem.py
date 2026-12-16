from pathlib import Path


class StorageFileSystem:

    def __init__(self, spark):

        self.spark = spark
        self.sc = spark.sparkContext

        self.jvm = self.sc._jvm

        self.conf = (
            self.sc._jsc
            .hadoopConfiguration()
        )

        self.conf.set(
            "dfs.replication",
            "1"
        )

        self.conf.set(
            "dfs.client.use.datanode.hostname",
            "true"
        )

    def _path(self, value):

        value = str(value)

        if "://" not in value:
            value = (
                Path(value)
                .resolve()
                .as_uri()
            )

        return (
            self.jvm
            .org.apache.hadoop.fs
            .Path(value)
        )

    def _resolve(self, value):

        path = self._path(value)

        fs = path.getFileSystem(
            self.conf
        )

        return fs, path

    def get_scheme(self, value):

        fs, _ = self._resolve(value)

        return str(
            fs.getUri().getScheme()
        )

    def exists(self, value):

        fs, path = self._resolve(value)

        return bool(
            fs.exists(path)
        )

    def mkdirs(self, value):

        fs, path = self._resolve(value)

        if fs.exists(path):

            if not fs.getFileStatus(
                path
            ).isDirectory():
                raise NotADirectoryError(
                    str(value)
                )

            return True

        if not fs.mkdirs(path):
            raise OSError(
                f"Cannot create directory: {value}"
            )

        return True

    def list_status(self, value):

        fs, path = self._resolve(value)

        result = []

        for item in fs.listStatus(path):

            result.append({
                "path": str(
                    item.getPath().toString()
                ),
                "name": str(
                    item.getPath().getName()
                ),
                "is_directory": bool(
                    item.isDirectory()
                ),
                "size_bytes": int(
                    item.getLen()
                ),
                "replication": int(
                    item.getReplication()
                )
            })

        return result

    def content_summary(self, value):

        fs, path = self._resolve(value)

        summary = fs.getContentSummary(path)

        return {
            "size_bytes": int(
                summary.getLength()
            ),
            "size_mib": round(
                summary.getLength()
                / 1024 / 1024,
                4
            ),
            "file_count": int(
                summary.getFileCount()
            ),
            "directory_count": int(
                summary.getDirectoryCount()
            ),
            "space_consumed_bytes": int(
                summary.getSpaceConsumed()
            )
        }

    def copy_from_local(
        self,
        source,
        target
    ):

        source = Path(source).resolve()

        if not source.is_file():
            raise FileNotFoundError(source)

        fs, dst = self._resolve(target)

        if fs.getUri().getScheme() != "hdfs":
            raise ValueError(
                "Target must be HDFS"
            )

        if fs.exists(dst):
            raise FileExistsError(target)

        parent = dst.getParent()

        if not fs.exists(parent):
            if not fs.mkdirs(parent):
                raise OSError(
                    "Cannot create target parent"
                )

        src = self._path(
            source.as_uri()
        )

        fs.copyFromLocalFile(
            False,
            False,
            src,
            dst
        )

        status = fs.getFileStatus(dst)

        if status.getLen() != source.stat().st_size:
            raise IOError(
                "Uploaded file size mismatch"
            )

        return True

    def copy_to_local(
        self,
        source,
        target
    ):

        fs, src = self._resolve(source)

        if fs.getUri().getScheme() != "hdfs":
            raise ValueError(
                "Source must be HDFS"
            )

        if not fs.exists(src):
            raise FileNotFoundError(source)

        target = Path(target).resolve()

        if target.exists():
            raise FileExistsError(target)

        target.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        dst = self._path(
            target.as_uri()
        )

        fs.copyToLocalFile(
            False,
            src,
            dst,
            True
        )

        if not target.exists():
            raise IOError(
                "Download target not found"
            )

        return True