"""Files connector: CSV, JSON, Parquet, Avro, ORC, text and XML drops.

Files arrive in the landing zone already (landing/raw/<source>/<object>/incoming/), so for this
connector the landing step is the drop itself and the engine skips the extract copy.
  * INCREMENTAL: Auto Loader (cloudFiles) streaming read, run with trigger(availableNow=True);
    Auto Loader's checkpoint remembers which files were processed, so no watermark is needed.
  * FULL: plain batch read of every file in the folder, written with overwrite.
"""

from __future__ import annotations

import os
from typing import Any

from mdif.config.enums import ConnectorType, LoadType
from mdif.connectors.base import BaseConnector, ReadRequest, ReadResult, TestResult, register_connector
from mdif.logging.error_classifier import MdifConfigError

FORMATS = {"csv", "json", "parquet", "avro", "orc", "text", "xml"}
# connector_options keys that are Auto Loader settings (sent with the cloudFiles. prefix)
AUTOLOADER_KEYS = {"schemaHints", "schemaEvolutionMode", "inferColumnTypes", "maxFilesPerTrigger",
                   "maxBytesPerTrigger", "includeExistingFiles", "useStrictGlobber", "allowOverwrites"}
RESERVED_KEYS = {"format", "path", "demo_files"}   # demo_files: mdif ships sample drops for this dataset


@register_connector(ConnectorType.FILES)
class FilesConnector(BaseConnector):
    capabilities = frozenset({"batch", "incremental", "stream"})

    def _path(self, request: ReadRequest) -> str:
        path = request.dataset.connector_options.get("path") or request.landing_incoming_path
        if not path:
            raise MdifConfigError(f"MdifConfigError: no path for files dataset '{request.dataset.dataset_id}'")
        return str(path)

    @staticmethod
    def _format(opts: dict[str, Any]) -> str:
        fmt = str(opts.get("format", "csv")).lower()
        if fmt not in FORMATS:
            raise MdifConfigError(f"MdifConfigError: file format '{fmt}' not supported; use one of {sorted(FORMATS)}")
        return fmt

    @staticmethod
    def _plain_options(opts: dict[str, Any]) -> dict[str, str]:
        return {k: _s(v) for k, v in opts.items() if k not in RESERVED_KEYS and k not in AUTOLOADER_KEYS}

    @staticmethod
    def has_files(path: str) -> bool | None:
        """True/False for Volume or local paths; None when we cannot tell (cloud URIs)."""
        if not path.startswith("/"):
            return None
        if not os.path.isdir(path):
            return False
        for _root, _dirs, files in os.walk(path):
            if any(not f.startswith((".", "_")) for f in files):
                return True
        return False

    def test_connection(self) -> TestResult:
        root = self.connection.host or ""
        if root and root.startswith("/") and not os.path.isdir(root):
            return TestResult(False, 0, f"path {root} does not exist")
        return TestResult(True, 0, "files connector reads from the landing Volume; nothing to connect to")

    def read_batch(self, request: ReadRequest) -> ReadResult:
        ds = request.dataset
        opts = dict(ds.connector_options or {})
        fmt = self._format(opts)
        path = self._path(request)
        present = self.has_files(path)
        if present is False:
            return ReadResult(df=None, notes={"path": path, "skip_reason": f"no files in {path}"})

        if request.effective_load_type == LoadType.FULL:
            reader = self.spark.read.format(fmt)
            for k, v in self._plain_options(opts).items():
                reader = reader.option(k, v)
            if "schemaHints" in opts and fmt in ("csv", "json"):
                reader = reader.option("inferSchema", "true")
            df = reader.load(path)
        else:
            if not request.checkpoint_path:
                raise MdifConfigError("MdifConfigError: incremental file loads need a checkpoint path")
            reader = (self.spark.readStream.format("cloudFiles")
                      .option("cloudFiles.format", fmt)
                      .option("cloudFiles.schemaLocation", f"{request.checkpoint_path}/schema"))
            for k in AUTOLOADER_KEYS & set(opts):
                reader = reader.option(f"cloudFiles.{k}", _s(opts[k]))
            for k, v in self._plain_options(opts).items():
                reader = reader.option(k, v)
            df = reader.load(path)

        from pyspark.sql import functions as F

        df = (df.withColumn("_source_file", F.col("_metadata.file_path"))
                .withColumn("_file_modification_time", F.col("_metadata.file_modification_time")))
        return ReadResult(df=df, source_query=None, has_watermark_column=False,
                          notes={"path": path, "format": fmt, "streaming": request.effective_load_type != LoadType.FULL})


def _s(v: Any) -> str:
    return str(v).lower() if isinstance(v, bool) else str(v)
