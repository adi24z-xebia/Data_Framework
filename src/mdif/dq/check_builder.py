"""Turns dq.rule_mapping rows (+ their dq.rule_definition) into DQX metadata checks.

Ported from MOHESR nb_dq_shared.build_check_v2. Pure Python (no DQX import), so the control-plane
app can preview the generated checks. A mapping whose columns are missing from the data, whose
rule is unknown or inactive, or whose arguments are incomplete becomes a SkippedCheck with a reason
instead of failing the whole run.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from mdif.dq.models import RuleDefinition, RuleMapping

# Functions whose arguments use "columns" (list) instead of "column".
MULTI_COLUMN = {"is_unique", "foreign_key", "foreign_key_typesafe", "is_timeliness_valid"}


@dataclass
class BuiltCheck:
    mapping: RuleMapping
    definition: RuleDefinition
    check: dict[str, Any]
    columns: list[str]


@dataclass
class SkippedCheck:
    check_name: str
    rule_code: str
    reason: str


@dataclass
class CheckSet:
    built: list[BuiltCheck] = field(default_factory=list)
    skipped: list[SkippedCheck] = field(default_factory=list)

    @property
    def checks(self) -> list[dict[str, Any]]:
        return [b.check for b in self.built]

    def by_name(self) -> dict[str, BuiltCheck]:
        return {b.check["name"]: b for b in self.built}


def _columns(m: RuleMapping) -> list[str]:
    cols = list(m.check_columns) if m.check_columns else ([m.column_name] if m.column_name else [])
    return [c for c in cols if c]


def _quote_dotted(c: str) -> str:
    """Dotted source names (MOHESR 'OBF1.1.D') must be backticked or Spark reads struct fields."""
    return f"`{c}`" if "." in c and not c.startswith("`") else c


def build_arguments(fn: str, m: RuleMapping, columns: list[str],
                    resolve_table: Callable[[str], str]) -> dict[str, Any]:
    cols = [_quote_dotted(c) for c in columns]
    col = cols[0] if cols else None

    def need(cond: bool, what: str) -> None:
        if not cond:
            raise ValueError(f"{fn} needs {what}")

    if fn in ("is_not_null", "is_not_empty", "is_valid_date", "is_valid_timestamp",
              "is_parseable_date_multiformat"):
        need(col, "column_name")
        return {"column": col}
    if fn == "is_not_null_and_not_empty":
        need(col, "column_name")
        return {"column": col, "trim_strings": True}
    if fn in ("is_in_list", "is_not_null_and_is_in_list", "is_not_in_list"):
        need(col, "column_name")
        need(bool(m.allowed_values), "allowed_values")
        return {"column": col, "allowed": list(m.allowed_values)}
    if fn == "regex_match":
        need(col, "column_name")
        need(bool(m.regex_pattern), "regex_pattern")
        return {"column": col, "regex": m.regex_pattern, "negate": bool(m.regex_negate)}
    if fn == "is_unique":
        need(bool(cols), "column_name or check_columns")
        return {"columns": cols}
    if fn in ("foreign_key", "foreign_key_typesafe"):
        need(bool(cols), "check_columns")
        need(bool(m.lookup_table), "lookup_table")
        ref_cols = list(m.lookup_columns) or list(columns)
        need(len(ref_cols) == len(cols), "lookup_columns matching check_columns")
        return {"columns": cols, "ref_columns": ref_cols, "ref_table": resolve_table(str(m.lookup_table))}
    if fn == "is_in_range":
        need(col, "column_name")
        need(m.min_value is not None or m.max_value is not None, "min_value and/or max_value")
        return {"column": col, "min_limit": m.min_value, "max_limit": m.max_value}
    if fn == "is_not_in_future":
        need(col, "column_name")
        return {"column": col, "offset": 0}
    if fn == "sql_expression":
        need(bool(m.sql_expression), "sql_expression (true = row passes)")
        args: dict[str, Any] = {"expression": m.sql_expression, "msg": f"{m.check_name} failed"}
        if cols:
            args["columns"] = cols
        return args
    if fn == "is_non_negative_number":
        need(col, "column_name")
        return {"column": col, **({"min_limit": float(m.min_value)} if m.min_value is not None else {})}
    if fn == "is_positive_number_in_range":
        need(col, "column_name")
        return {"column": col, **({"max_limit": float(m.max_value)} if m.max_value is not None else {})}
    if fn in ("is_whole_number", "is_number_between"):
        need(col, "column_name")
        if fn == "is_number_between":
            need(m.min_value is not None and m.max_value is not None, "min_value and max_value")
        args = {"column": col}
        if m.min_value is not None:
            args["min_limit"] = float(m.min_value)
        if m.max_value is not None:
            args["max_limit"] = float(m.max_value)
        return args
    if fn == "is_not_greater_than_other_column":
        need(len(cols) == 2, "check_columns [column, other_column]")
        return {"column": cols[0], "other_column": cols[1]}
    if fn == "is_date_ordered":
        need(len(cols) == 2, "check_columns [start_column, end_column]")
        return {"start_column": cols[0], "end_column": cols[1]}
    if fn in ("is_min_length_text",):
        need(col, "column_name")
        return {"column": col, "min_length": int(m.min_value or 1)}
    if fn == "is_not_placeholder":
        need(col, "column_name")
        need(bool(m.allowed_values), "allowed_values (the placeholder codes)")
        return {"column": col, "placeholders": list(m.allowed_values)}
    if fn == "is_valid_email_basic":
        need(col, "column_name")
        return {"column": col}
    if fn == "is_date_in_range":
        need(col, "column_name")
        return {"column": col}
    if fn == "is_timeliness_valid":
        need(bool(cols), "check_columns")
        return {"columns": cols, **({"max_days": int(m.max_value)} if m.max_value is not None else {})}
    raise ValueError(f"no argument mapping for '{fn}'; put the full DQX arguments in check_args")


def build_checks(mappings: list[RuleMapping], definitions: dict[str, RuleDefinition], available_columns: list[str],
                 resolve_table: Callable[[str], str], custom_functions: set[str] | None = None) -> CheckSet:
    available = {c.lower() for c in available_columns}
    out = CheckSet()
    seen: set[str] = set()
    for m in mappings:
        if not m.is_active:
            continue
        d = definitions.get(m.rule_code)
        if d is None:
            out.skipped.append(SkippedCheck(m.check_name, m.rule_code, f"unknown rule_code '{m.rule_code}'"))
            continue
        if not d.is_active:
            out.skipped.append(SkippedCheck(m.check_name, m.rule_code, f"rule '{m.rule_code}' is inactive"))
            continue
        if m.check_name in seen:
            out.skipped.append(SkippedCheck(m.check_name, m.rule_code, "duplicate check_name for this dataset"))
            continue
        fn = d.check_function
        if d.is_custom and custom_functions is not None and fn not in custom_functions:
            out.skipped.append(SkippedCheck(m.check_name, m.rule_code,
                                            f"custom check '{fn}' is not registered (missing domain pack?)"))
            continue
        cols = _columns(m)
        missing = [c for c in cols if c.lower() not in available]
        if missing:
            out.skipped.append(SkippedCheck(m.check_name, m.rule_code, f"missing column(s) {missing}"))
            continue
        try:
            args = dict(m.check_args) if m.check_args else build_arguments(fn, m, cols, resolve_table)
        except ValueError as exc:
            out.skipped.append(SkippedCheck(m.check_name, m.rule_code, str(exc)))
            continue
        check: dict[str, Any] = {
            "name": m.check_name,
            "criticality": str(m.criticality.value if hasattr(m.criticality, "value") else m.criticality),
            "check": {"function": fn, "arguments": args},
            "user_metadata": {"rule_code": m.rule_code, "dq_dimension": d.dq_dimension,
                              "mapping_id": m.mapping_id, "attribute": ",".join(cols) or m.check_name},
        }
        if m.row_filter:
            check["filter"] = m.row_filter
        out.built.append(BuiltCheck(m, d, check, cols))
        seen.add(m.check_name)
    return out
