"""Data quality after Bronze, with DQX.

Input is exactly the Bronze rows written by one load execution (_execution_id), so DQ never re-checks
old data and every rule change can be replayed from Bronze. Rules are authored in dq.rule_mapping,
compiled to DQX checks, saved to DQX's checks table (dq.dqx_checks, run_config_name = dataset_id) with
DQX's TableChecksStorageConfig, loaded back from it and applied. Per dataset.dq_mode:

  quarantine  rows with errors (or warnings, DQX semantics) -> quarantine.<table>_quarantine
              rows without errors -> silver.<table>; on scd1 / merge datasets a key that now fails is
              removed from Silver until it passes again; on scd2 its current version is closed
  flag        every row -> silver.<table> with _errors, _warnings, _dq_has_errors, _dq_has_warnings
  off         every row -> silver.<table> unchecked

dq_error_threshold_pct breached -> status Failed_DQ; with dq_failure_policy=fail_closed nothing is
written to Silver for that batch. A DQX engine error with fail_open passes the batch on unchecked
(MOHESR behaviour) but is always logged as ENGINE_ERROR.

Before DQ the Bronze rows are cast and renamed per meta.dataset_column (engine.transform), so DQ rules and
silver_keys use the Silver column names; mask_rule is applied after DQ, before Silver / quarantine / samples.
The Silver write follows dataset.silver_load_type (append | overwrite | scd1 | scd2), or the Bronze write mode
of the run when it is empty.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import partial
from typing import Any

from mdif.config.enums import DQFailurePolicy, DQMode, ExecutionStatus, SilverLoadType, WriteMode
from mdif.config.models import DatasetConfig
from mdif.config.naming import Naming
from mdif.dq.check_builder import CheckSet, SkippedCheck, build_checks
from mdif.dq.models import RuleDefinition
from mdif.engine.audit import business_columns
from mdif.engine.transform import apply_columns, mask_columns
from mdif.engine.writer import close_current, delete_keys, scd2_merge, write_batch
from mdif.logging.error_classifier import classify
from mdif.logging.run_logger import RunLogger, new_id
from mdif.metadata.repository import MetadataRepository
from mdif.utils.sql import quote_ident, sql_literal

DQ_COLUMNS = ("_errors", "_warnings", "_dq_has_errors", "_dq_has_warnings")


class DQThresholdBreached(RuntimeError):
    """Message contains 'DQThresholdBreached' -> classified DATA_QUALITY (never retried)."""


@dataclass
class DQOutcome:
    dataset_id: str
    dq_run_id: str
    status: str                      # Succeeded | Failed_DQ | ENGINE_ERROR | Skipped
    mode: str
    execution_id: str | None = None
    input_rows: int = 0
    valid_rows: int = 0
    error_rows: int = 0
    warning_rows: int = 0
    error_pct: float = 0.0
    checks_applied: int = 0
    skipped: list[SkippedCheck] = field(default_factory=list)
    per_check: list[dict[str, Any]] = field(default_factory=list)
    message: str | None = None


def default_engine_factory(spark: Any) -> Any:
    from databricks.labs.dqx.engine import DQEngine
    from databricks.sdk import WorkspaceClient

    return DQEngine(WorkspaceClient(), spark=spark)


def default_custom_functions() -> dict[str, Callable]:
    from mdif.dq.custom_checks import CORE_CUSTOM_CHECKS

    return dict(CORE_CUSTOM_CHECKS)


def register_custom_functions(functions: dict[str, Callable]) -> None:
    from mdif.dq.custom_checks import register_with_dqx

    register_with_dqx(functions)


class DQRunner:
    SAMPLE_LIMIT = 100

    def __init__(self, spark: Any, naming: Naming, repo: MetadataRepository, logger: RunLogger,
                 engine_factory: Callable[[Any], Any] = default_engine_factory,
                 custom_functions: dict[str, Callable] | None = None, log: Callable[[str], None] = print):
        self.spark = spark
        self.n = naming
        self.repo = repo
        self.logger = logger
        self.engine_factory = engine_factory
        self.custom_functions = custom_functions
        self.log = log
        self._definitions: dict[str, RuleDefinition] | None = None

    # ------------------------------------------------------------------ helpers
    def definitions(self) -> dict[str, RuleDefinition]:
        if self._definitions is None:
            self._definitions = {d.rule_code: d for d in self.repo.list("rule_definition")}  # type: ignore[attr-defined]
        return self._definitions

    def customs(self) -> dict[str, Callable]:
        if self.custom_functions is None:
            self.custom_functions = default_custom_functions()
            register_custom_functions(self.custom_functions)   # so DQX's checks-table storage accepts them
        return self.custom_functions

    def resolve_table(self, name: str) -> str:
        """Lookup tables: a bare name is a Bronze table of this project; dotted names are used as given."""
        return name if "." in name else self.n.fq_table("bronze", name)

    def build(self, ds: DatasetConfig, columns: list[str]) -> CheckSet:
        mappings = self.repo.list("rule_mapping", {"project_code": self.n.project.project_code,
                                                   "dataset_id": ds.dataset_id}, active_only=True)
        checkset = build_checks(mappings, self.definitions(), columns, self.resolve_table,  # type: ignore[arg-type]
                                set(self.customs()))
        from databricks.labs.dqx.engine import DQEngine

        valid = []
        for b in checkset.built:
            ref = b.check["check"]["arguments"].get("ref_table")
            if ref and not self.table_exists(ref):
                checkset.skipped.append(SkippedCheck(b.mapping.check_name, b.mapping.rule_code,
                                                     f"lookup table {ref} does not exist yet (not loaded?)"))
                continue
            status = DQEngine.validate_checks([b.check], custom_check_functions=self.customs())
            if status.has_errors:
                checkset.skipped.append(SkippedCheck(b.mapping.check_name, b.mapping.rule_code,
                                                     f"invalid check: {'; '.join(map(str, status.errors))[:500]}"))
            else:
                valid.append(b)
        checkset.built = valid
        return checkset

    # ------------------------------------------------------------------ run
    def run(self, ds: DatasetConfig, batch_id: str, load_execution_id: str, write_mode: WriteMode,
            attempt: int = 1) -> DQOutcome:
        from pyspark.sql import functions as F

        mode = ds.effective_dq_mode(self.n.project)
        bronze, silver = self.n.bronze_table(ds), self.n.silver_table(ds)
        quarantine = self.n.quarantine_table(ds)
        dq_run_id = new_id()
        out = DQOutcome(ds.dataset_id, dq_run_id, "Succeeded", str(mode))
        started = _now()

        silver_mode = ds.silver_write_mode(write_mode)
        with self.logger.execution(batch_id, ds.dataset_id, attempt, stage="dq", target_table=silver,
                                   write_mode=silver_mode) as ex:
            out.execution_id = ex.execution_id
            shaped = apply_columns(self.read_bronze(bronze, load_execution_id), self.columns(ds))
            df, keys = shaped.df, ds.resolved_silver_keys(shaped.renames)
            masked = partial(mask_columns, masks=shaped.masks)
            for c in shaped.missing:
                self.log(f"[dq] {ds.dataset_id}: dataset_column '{c}' is not in the batch; skipped")
            out.input_rows = df.count()
            ex.update(rows_read=out.input_rows)
            if out.input_rows == 0:
                out.status = "Skipped"
                ex.skip("no Bronze rows for this load execution")
                self._log_run(ds, out, batch_id, started, silver, None)
                return out

            if mode == DQMode.OFF:
                self._write_silver(ds, masked(df).withColumn("_dq_run_id", F.lit(dq_run_id)), silver, silver_mode,
                                   keys)
                out.valid_rows = out.input_rows
                self._log_run(ds, out, batch_id, started, silver, None)
                ex.succeed(rows_written=out.valid_rows, details={"dq_mode": "off", "dq_run_id": dq_run_id,
                                                                 "silver_load_type": str(silver_mode),
                                                                 "columns": shaped.summary()})
                return out

            checkset = self.build(ds, df.columns)
            out.checks_applied, out.skipped = len(checkset.built), checkset.skipped
            for s in checkset.skipped:
                self.log(f"[dq] {ds.dataset_id}: skipped check {s.check_name}: {s.reason}")

            try:
                engine = self.engine_factory(self.spark) if checkset.built else None
                checks = self.sync_checks(engine, ds, checkset.checks)
                annotated, err_col, warn_col = self._apply(engine, df, checks)
            except Exception as exc:  # noqa: BLE001 - engine failure handled by policy
                info = classify(exc)
                out.status, out.message = "ENGINE_ERROR", info.message[:2000]
                if ds.dq_failure_policy == DQFailurePolicy.FAIL_OPEN:
                    self._write_silver(ds, masked(df).withColumn("_dq_run_id", F.lit(dq_run_id)), silver,
                                       silver_mode, keys)
                    out.valid_rows = out.input_rows
                self._log_run(ds, out, batch_id, started, silver, None)
                ex.fail(exc, details={"dq_run_id": dq_run_id, "policy": str(ds.dq_failure_policy)})
                return out

            annotated = masked(annotated).withColumn("_dq_run_id", F.lit(dq_run_id))   # DQ saw raw values
            totals = annotated.agg(
                F.sum(F.col("_dq_has_errors").cast("int")).alias("e"),
                F.sum(F.col("_dq_has_warnings").cast("int")).alias("w"),
                F.sum((~F.col("_dq_has_errors")).cast("int")).alias("v"),
            ).collect()[0]
            out.error_rows, out.warning_rows, out.valid_rows = int(totals["e"] or 0), int(totals["w"] or 0), \
                int(totals["v"] or 0)
            out.error_pct = round(100.0 * out.error_rows / out.input_rows, 4)
            out.per_check = self._per_check(annotated, err_col, warn_col, checkset)

            breached = ds.dq_error_threshold_pct is not None and out.error_pct > ds.dq_error_threshold_pct
            if breached:
                out.status = "Failed_DQ"
                out.message = (f"DQThresholdBreached: {out.error_pct}% rows with errors > "
                               f"threshold {ds.dq_error_threshold_pct}%")

            written_to_silver = 0
            if not (breached and ds.dq_failure_policy == DQFailurePolicy.FAIL_CLOSED):
                if mode == DQMode.FLAG:
                    self._write_silver(ds, annotated, silver, silver_mode, keys)
                    written_to_silver = out.input_rows
                else:
                    good = annotated.where(~F.col("_dq_has_errors")).drop(err_col, "_dq_has_errors")
                    self._write_silver(ds, good, silver, silver_mode, keys)
                    written_to_silver = out.valid_rows
                    if out.error_rows:
                        self._retire_failing_keys(silver, annotated.where(F.col("_dq_has_errors")), silver_mode,
                                                  keys)
            q_table = None
            if mode == DQMode.QUARANTINE and (out.error_rows or out.warning_rows):
                q_table = quarantine
                bad = (annotated.where(F.col("_dq_has_errors") | F.col("_dq_has_warnings"))
                       .withColumn("_quarantined_at", F.current_timestamp()))
                write_batch(self.spark, bad, quarantine, ds, WriteMode.APPEND, {"mergeSchema": "true"}, keys=keys)

            self._write_samples(ds, annotated, err_col, warn_col, dq_run_id, keys)
            self._write_check_results(ds, out, checkset)
            self._log_run(ds, out, batch_id, started, silver, q_table)
            details = {"dq_run_id": dq_run_id, "dq_mode": str(mode), "error_pct": out.error_pct,
                       "checks_applied": out.checks_applied, "checks_skipped": len(out.skipped),
                       "quarantine_table": q_table, "silver_load_type": str(silver_mode),
                       "columns": shaped.summary()}
            if breached:
                ex.fail(DQThresholdBreached(out.message), status=ExecutionStatus.FAILED_DQ,
                        rows_written=written_to_silver, details=details)
            else:
                ex.succeed(rows_written=written_to_silver, details=details)
            self.log(f"[dq] {ds.dataset_id}: {out.status} mode={mode} rows={out.input_rows} "
                     f"errors={out.error_rows} warnings={out.warning_rows} checks={out.checks_applied} "
                     f"skipped={len(out.skipped)}")
            return out

    # ------------------------------------------------------------------ table access (overridable in tests)
    def read_bronze(self, bronze: str, load_execution_id: str) -> Any:
        from pyspark.sql import functions as F

        return self.spark.table(bronze).where(F.col("_execution_id") == F.lit(load_execution_id))

    def table_exists(self, fq_table: str) -> bool:
        return bool(self.spark.catalog.tableExists(fq_table))

    def columns(self, ds: DatasetConfig) -> list[Any]:
        """meta.dataset_column rows of this dataset (cast / mask / rename on the way to Silver)."""
        return self.repo.list("dataset_column", {"project_code": self.n.project.project_code,
                                                 "dataset_id": ds.dataset_id})

    def append_table(self, fq_table: str, df: Any) -> None:
        df.write.format("delta").mode("append").saveAsTable(fq_table)

    # ------------------------------------------------------------------ internals
    def sync_checks(self, engine: Any, ds: DatasetConfig, checks: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Save this dataset's compiled checks to DQX's checks table and load them back from it.

        Uses DQX's own storage (TableChecksStorageConfig, run_config_name = dataset_id, mode overwrite), so
        <prefix>_dq.dqx_checks always holds exactly the checks that ran. DQX skips the write when the rule
        set's fingerprint is unchanged.
        """
        table = self.n.dqx_checks_table
        if not checks:
            self.logger.x.execute(f"DELETE FROM {self.n.fq_table('dq', 'dqx_checks')} "
                                  f"WHERE run_config_name = {sql_literal(ds.dataset_id)}")
            return []
        from databricks.labs.dqx.config import TableChecksStorageConfig

        cfg = TableChecksStorageConfig(location=table, run_config_name=ds.dataset_id, mode="overwrite")
        engine.save_checks(checks, config=cfg)
        return engine.load_checks(config=cfg)

    def _apply(self, engine: Any, df: Any, checks: list[dict[str, Any]]) -> tuple[Any, str, str]:
        from pyspark.sql import functions as F

        if not checks:
            empty = df.withColumn("_dq_has_errors", F.lit(False)).withColumn("_dq_has_warnings", F.lit(False))
            return empty, "_errors", "_warnings"
        res = engine.apply_checks_by_metadata(df, checks, custom_check_functions=self.customs())
        annotated = res[0] if isinstance(res, tuple) else res
        added = [c for c in annotated.columns if c not in df.columns]
        err_col = next((c for c in added if "error" in c.lower()), "_errors")
        warn_col = next((c for c in added if "warn" in c.lower()), "_warnings")
        return (annotated.withColumn("_dq_has_errors", _has_entries(annotated, err_col))
                         .withColumn("_dq_has_warnings", _has_entries(annotated, warn_col)),
                err_col, warn_col)

    def _per_check(self, annotated: Any, err_col: str, warn_col: str, checkset: CheckSet) -> list[dict[str, Any]]:
        from pyspark.sql import functions as F

        counts: dict[str, dict[str, int]] = {}
        for col, kind in ((err_col, "error_rows"), (warn_col, "warning_rows")):
            if col not in annotated.columns:
                continue
            rows = (annotated.select(F.explode(F.col(col)).alias("r")).where(_not_skipped(annotated, col))
                    .groupBy(F.col("r.name").alias("name")).count().collect())
            for r in rows:
                counts.setdefault(r["name"], {"error_rows": 0, "warning_rows": 0})[kind] = int(r["count"])
        out = []
        for b in checkset.built:
            c = counts.get(b.check["name"], {"error_rows": 0, "warning_rows": 0})
            out.append({"check_name": b.check["name"], "rule_code": b.mapping.rule_code,
                        "criticality": b.check["criticality"], "dq_dimension": b.definition.dq_dimension,
                        "attribute": ",".join(b.columns) or None, **c})
        return out

    def _write_silver(self, ds: DatasetConfig, df: Any, silver: str, mode: WriteMode | SilverLoadType,
                      keys: list[str]) -> None:
        if mode == SilverLoadType.SCD2:
            scd2_merge(self.spark, df, silver, ds, keys, ds.scd2_track_columns)
        else:
            write_batch(self.spark, df, silver, ds, mode, {"mergeSchema": "true"}, merge_only_changed=False,
                        keys=keys)

    def _retire_failing_keys(self, silver: str, failing: Any, mode: WriteMode | SilverLoadType,
                             keys: list[str]) -> None:
        """Quarantine mode: a key that fails now must not stay valid in Silver (merge: delete; scd2: close)."""
        if mode == WriteMode.MERGE:
            delete_keys(self.spark, silver, failing, keys)
        elif mode == SilverLoadType.SCD2:
            close_current(self.spark, silver, failing, keys)

    def _write_samples(self, ds: DatasetConfig, annotated: Any, err_col: str, warn_col: str, dq_run_id: str,
                       keys: list[str]) -> None:
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        biz = business_columns([c for c in annotated.columns if c not in DQ_COLUMNS and c not in (err_col, warn_col)
                                and c != "_dq_run_id"])
        record_json = F.to_json(F.struct(*[F.col(f"`{c}`") for c in biz]))
        keys = [k for k in keys if k in annotated.columns]
        key = F.concat_ws("|", *[F.col(f"`{k}`").cast("string") for k in keys]) if keys \
            else F.lit(None).cast("string")
        parts = []
        for col, crit in ((err_col, "error"), (warn_col, "warn")):
            if col in annotated.columns:
                parts.append(annotated.select(F.explode(F.col(col)).alias("r"), record_json.alias("record_json"),
                                              key.alias("record_key"))
                             .where(_not_skipped(annotated, col)).withColumn("criticality", F.lit(crit)))
        if not parts:
            return
        exploded = parts[0] if len(parts) == 1 else parts[0].unionByName(parts[1])
        w = Window.partitionBy("r.name", "criticality").orderBy("record_key")
        sample = (exploded.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") <= self.SAMPLE_LIMIT)
                  .select(F.expr("uuid()").alias("sample_id"), F.lit(dq_run_id).alias("dq_run_id"),
                          F.lit(self.n.project.project_code).alias("project_code"),
                          F.lit(ds.dataset_id).alias("dataset_id"), F.col("r.name").alias("check_name"),
                          F.col("criticality"), F.col("record_key"),
                          F.concat_ws(",", F.col("r.columns")).alias("failed_columns"),
                          F.col("r.message").alias("failed_value"), F.col("record_json"),
                          F.current_timestamp().alias("captured_at")))
        self.append_table(self.n.fq_table("dq", "failure_sample"), sample)

    def _write_check_results(self, ds: DatasetConfig, out: DQOutcome, checkset: CheckSet) -> None:
        if not out.per_check:
            return
        cols = ("result_id", "dq_run_id", "project_code", "dataset_id", "rule_code", "check_name", "criticality",
                "dq_dimension", "attribute", "input_rows", "error_rows", "warning_rows", "pass_rate", "run_date",
                "recorded_at")
        now = _now()
        rows = []
        for c in out.per_check:
            failing = c["error_rows"] + c["warning_rows"]
            rows.append({"result_id": new_id(), "dq_run_id": out.dq_run_id, "project_code": self.n.project.project_code,
                         "dataset_id": ds.dataset_id, "rule_code": c["rule_code"], "check_name": c["check_name"],
                         "criticality": c["criticality"], "dq_dimension": c["dq_dimension"],
                         "attribute": c["attribute"], "input_rows": out.input_rows, "error_rows": c["error_rows"],
                         "warning_rows": c["warning_rows"],
                         "pass_rate": round(1 - failing / out.input_rows, 6) if out.input_rows else None,
                         "run_date": now.date(), "recorded_at": now})
        values = ",\n".join("(" + ", ".join(sql_literal(r[c]) for c in cols) + ")" for r in rows)
        self.logger.x.execute(f"INSERT INTO {self.n.fq_table('dq', 'check_result')} "
                              f"({', '.join(quote_ident(c) for c in cols)}) VALUES\n{values}")

    def _log_run(self, ds: DatasetConfig, out: DQOutcome, batch_id: str, started: datetime, silver: str,
                 quarantine: str | None) -> None:
        cols = ("event_id", "dq_run_id", "project_code", "dataset_id", "execution_id", "batch_id", "dq_mode", "status",
                "checks_applied", "checks_skipped", "skipped_detail", "input_rows", "valid_rows", "error_rows",
                "warning_rows", "error_pct", "silver_table", "quarantine_table", "message", "started_at", "ended_at")
        import json

        row = {"event_id": new_id(), "dq_run_id": out.dq_run_id, "project_code": self.n.project.project_code,
               "dataset_id": ds.dataset_id, "execution_id": out.execution_id, "batch_id": batch_id,
               "dq_mode": out.mode, "status": out.status, "checks_applied": out.checks_applied,
               "checks_skipped": len(out.skipped),
               "skipped_detail": json.dumps([vars(s) for s in out.skipped]) if out.skipped else None,
               "input_rows": out.input_rows, "valid_rows": out.valid_rows, "error_rows": out.error_rows,
               "warning_rows": out.warning_rows, "error_pct": out.error_pct, "silver_table": silver,
               "quarantine_table": quarantine, "message": out.message, "started_at": started, "ended_at": _now()}
        self.logger.x.execute(f"INSERT INTO {self.n.fq_table('dq', 'dq_run_log')} "
                              f"({', '.join(quote_ident(c) for c in cols)}) VALUES "
                              f"({', '.join(sql_literal(row[c]) for c in cols)})")


def _has_skipped_field(df: Any, col: str) -> bool:
    dt = df.schema[col].dataType
    return hasattr(dt, "elementType") and "skipped" in getattr(dt.elementType, "names", [])


def _has_entries(df: Any, col: str) -> Any:
    """True when the DQX result array has at least one non-skipped entry (DQX 0.15 adds 'skipped')."""
    from pyspark.sql import functions as F

    if col not in df.columns:
        return F.lit(False)
    c = F.col(col)
    if _has_skipped_field(df, col):
        return F.when(c.isNull(), F.lit(False)).otherwise(F.exists(c, lambda x: ~F.coalesce(x["skipped"], F.lit(False))))
    return F.when(c.isNull(), F.lit(False)).otherwise(F.size(c) > 0)


def _not_skipped(df: Any, col: str) -> Any:
    from pyspark.sql import functions as F

    return ~F.coalesce(F.col("r.skipped"), F.lit(False)) if _has_skipped_field(df, col) else F.lit(True)


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)
