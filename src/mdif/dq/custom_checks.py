"""Core custom DQX checks, ported from MOHESR nb_dq_custom_checks (domain-neutral ones only).

Row checks return make_condition(condition_true_means_FAIL, message, alias).
Dataset checks return (condition, apply_fn) per the DQX dataset-check pattern.
MOHESR-specific checks (Emirates ID, academic periods, ...) belong in packs/mohesr.

Imports DQX at module load: import this module only where DQX is installed (job environment).

No `from __future__ import annotations` here: DQX validates check arguments against these functions'
type hints at runtime, and postponed (string) annotations break its isinstance checks.
"""

import uuid
from collections.abc import Callable

import pyspark.sql.functions as F
from databricks.labs.dqx.check_funcs import make_condition
from databricks.labs.dqx.rule import register_rule
from pyspark.sql import Column, DataFrame


def _num(col: Column) -> Column:
    """Lenient number: '12.5' -> 12.5, 'abc' -> NULL. try_cast because serverless runs ANSI mode,
    where a plain cast of 'abc' raises instead of returning NULL (MOHESR ran non-ANSI)."""
    return F.trim(col.cast("string")).try_cast("double")


def _blank(col: Column) -> Column:
    return col.isNull() | (F.trim(col.cast("string")) == "")


def _value_msg(column: str, text: str) -> Column:
    return F.concat_ws("", F.lit("Value '"), F.col(column).cast("string"), F.lit(f"' in {column} {text}"))


@register_rule("row")
def is_non_negative_number(column: str, min_limit: float = 0.0) -> Column:
    n = _num(F.col(column))
    bad = ~_blank(F.col(column)) & (n.isNull() | (n < F.lit(float(min_limit))))
    return make_condition(bad, _value_msg(column, f"is not a number >= {min_limit}"), f"{column}_is_non_negative_number")


@register_rule("row")
def is_positive_number_in_range(column: str, max_limit: float | None = None) -> Column:
    c = F.col(column)
    n = _num(c)
    bad = ~_blank(c) & (n.isNull() | (n <= 0))
    if max_limit is not None:
        bad = bad | (~_blank(c) & n.isNotNull() & (n > F.lit(float(max_limit))))
    text = "is not a number > 0" + (f" and <= {max_limit}" if max_limit is not None else "")
    return make_condition(bad, _value_msg(column, text), f"{column}_is_positive_number_in_range")


@register_rule("row")
def is_number_between(column: str, min_limit: float, max_limit: float) -> Column:
    c = F.col(column)
    n = _num(c)
    bad = ~_blank(c) & (n.isNull() | (n < F.lit(float(min_limit))) | (n > F.lit(float(max_limit))))
    return make_condition(bad, _value_msg(column, f"is not a number in [{min_limit}, {max_limit}]"),
                          f"{column}_is_number_between")


@register_rule("row")
def is_whole_number(column: str, min_limit: float | None = None, max_limit: float | None = None) -> Column:
    c = F.col(column)
    n = _num(c)
    bad = ~_blank(c) & (n.isNull() | (n != F.floor(n)))
    if min_limit is not None:
        bad = bad | (~_blank(c) & n.isNotNull() & (n < F.lit(float(min_limit))))
    if max_limit is not None:
        bad = bad | (~_blank(c) & n.isNotNull() & (n > F.lit(float(max_limit))))
    return make_condition(bad, _value_msg(column, "is not a whole number in range"), f"{column}_is_whole_number")


@register_rule("row")
def is_not_greater_than_other_column(column: str, other_column: str) -> Column:
    a, b = _num(F.col(column)), _num(F.col(other_column))
    bad = a.isNotNull() & b.isNotNull() & (a > b)
    return make_condition(bad, F.concat_ws("", F.lit(f"{column} ('"), F.col(column).cast("string"),
                                           F.lit(f"') exceeds {other_column}")),
                          f"{column}_is_not_greater_than_other_column")


@register_rule("row")
def is_date_ordered(start_column: str, end_column: str, strict: bool = False,
                    max_days_apart: int | None = None) -> Column:
    s, e = F.col(start_column), F.col(end_column)
    ok = s.isNotNull() & e.isNotNull() & ((e > s) if strict else (e >= s))
    if max_days_apart is not None:
        ok = ok & (F.datediff(e, s) <= max_days_apart)
    return make_condition(~ok, F.lit(f"{end_column} must be {'after' if strict else 'on/after'} {start_column}"),
                          f"{end_column}_is_date_ordered")


@register_rule("row")
def is_min_length_text(column: str, min_length: int = 1, deny_values: list[str] | None = None) -> Column:
    t = F.trim(F.col(column).cast("string"))
    ok = F.col(column).isNotNull() & (t != "") & (F.length(t) >= min_length)
    if deny_values:
        ok = ok & ~F.upper(t).isin(*[d.upper() for d in deny_values])
    return make_condition(~ok, F.concat_ws("", F.lit(f"{column} '"), t, F.lit(f"' must be >= {min_length} chars")),
                          f"{column}_is_min_length_text")


@register_rule("row")
def is_not_placeholder(column: str, placeholders: list[str]) -> Column:
    t = F.upper(F.trim(F.col(column).cast("string")))
    bad = F.col(column).isNotNull() & t.isin(*[p.upper() for p in placeholders])
    return make_condition(bad, F.concat_ws("", F.lit(f"{column} has placeholder value '"), t, F.lit("'")),
                          f"{column}_is_not_placeholder")


@register_rule("row")
def is_valid_email_basic(column: str, deny_substrings: list[str] | None = None) -> Column:
    e = F.lower(F.trim(F.col(column).cast("string")))
    ok = F.col(column).isNotNull() & (e != "") & e.rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    for d in deny_substrings or []:
        ok = ok & ~e.contains(d.lower())
    return make_condition(~ok, F.concat_ws("", F.lit("Invalid email '"), e, F.lit(f"' in {column}")),
                          f"{column}_is_valid_email_basic")


@register_rule("row")
def is_date_in_range(column: str, min_date: str = "1900-01-01", before_today: bool = True,
                     max_date: str | None = None) -> Column:
    c = F.col(column).cast("date")
    ok = F.col(column).isNotNull() & (c >= F.lit(min_date).cast("date"))
    if before_today:
        ok = ok & (c <= F.current_date())
    if max_date:
        ok = ok & (c <= F.lit(max_date).cast("date"))
    return make_condition(~ok, F.concat_ws("", F.lit(f"{column} '"), c.cast("string"),
                                           F.lit(f"' outside {min_date}..{'today' if before_today else max_date}")),
                          f"{column}_is_date_in_range")


@register_rule("row")
def is_parseable_date_multiformat(column: str) -> Column:
    s = F.trim(F.col(column).cast("string"))
    num = F.expr(f"try_cast(trim(cast(`{column}` AS STRING)) AS DOUBLE)")
    parsed = F.coalesce(
        F.expr(f"try_cast(trim(cast(`{column}` AS STRING)) AS TIMESTAMP)"),
        F.when((num >= 20000) & (num <= 80000),
               F.expr(f"date_add(date'1899-12-30', cast(try_cast(trim(cast(`{column}` AS STRING)) AS DOUBLE) AS INT))")
               .cast("timestamp")),
        F.when((num >= 1e8) & (num < 1e11), F.timestamp_seconds(num)),
        F.when((num >= 1e11) & (num < 1e14), F.timestamp_seconds(num / 1000)),
        F.expr(f"try_to_timestamp(trim(cast(`{column}` AS STRING)), 'M/d/yyyy')"),
        F.expr(f"try_to_timestamp(trim(cast(`{column}` AS STRING)), 'd/M/yyyy')"),
    )
    bad = F.col(column).isNotNull() & (s != "") & parsed.isNull()
    return make_condition(bad, F.concat_ws("", F.lit("Value '"), s, F.lit(f"' in {column} is not a recognizable date")),
                          f"{column}_is_parseable_date_multiformat")


@register_rule("row")
def is_timeliness_valid(columns: list[str], max_days: int | None = None) -> Column:
    parsed = F.coalesce(*[F.expr(f"try_cast(`{c}` AS TIMESTAMP)") for c in columns])
    ok = parsed.isNotNull()
    if max_days is not None:
        ok = ok & (F.datediff(F.current_date(), parsed.cast("date")) <= int(max_days))
    return make_condition(~ok, F.lit(f"COALESCE({', '.join(columns)}) is null or older than {max_days} day(s)"),
                          "timeliness_" + "_".join(c.lower() for c in columns))


@register_rule("dataset")
def foreign_key_typesafe(columns: list[str], ref_table: str, ref_columns: list[str]):
    """Composite FK comparing normalised text keys ('3', '3.0', 3 -> '3'), for key columns whose types
    differ between tables (native foreign_key compares structs, which must have identical types).
    NULL or blank in any key column passes."""
    sfx = uuid.uuid4().hex[:8]
    match_col = f"__fk_match_{sfx}"
    key_cols = [f"__k{i}_{sfx}" for i in range(len(ref_columns))]

    def _norm(name: str) -> Column:
        d = F.expr(f"try_cast(`{name.strip('`')}` AS DOUBLE)")
        return (F.when(d.isNotNull() & (d == F.floor(d)), d.cast("bigint").cast("string"))
                .otherwise(F.trim(F.expr(f"cast(`{name.strip('`')}` AS STRING)"))))

    def apply(df: DataFrame, spark=None, ref_dfs=None) -> DataFrame:
        session = spark or df.sparkSession
        ref = (ref_dfs or {}).get(ref_table)
        if ref is None:
            ref = session.table(ref_table)
        agg = (ref.select(*[_norm(rc).alias(k) for rc, k in zip(ref_columns, key_cols, strict=True)])
               .dropDuplicates(key_cols).withColumn(match_col, F.lit(True)))
        cond = None
        for c, k in zip(columns, key_cols, strict=True):
            cnd = _norm(c) == F.col(k)
            cond = cnd if cond is None else (cond & cnd)
        return df.join(F.broadcast(agg), on=cond, how="left").drop(*key_cols)

    any_null = F.lit(False)
    for c in columns:
        cc = F.col(c)
        any_null = any_null | cc.isNull() | (F.trim(cc.cast("string")) == "")
    condition = make_condition(~any_null & F.col(match_col).isNull(),
                               F.lit(f"No match in {ref_table} for key ({', '.join(columns)})"),
                               "foreign_key_typesafe_" + "_".join(c.lower().strip("`") for c in columns))
    return condition, apply


CORE_CUSTOM_CHECKS: dict[str, Callable] = {f.__name__: f for f in [
    is_non_negative_number, is_positive_number_in_range, is_number_between, is_whole_number,
    is_not_greater_than_other_column, is_date_ordered, is_min_length_text, is_not_placeholder,
    is_valid_email_basic, is_date_in_range, is_parseable_date_multiformat, is_timeliness_valid,
    foreign_key_typesafe,
]}


def register_with_dqx(functions: dict[str, Callable] | None = None) -> list[str]:
    """Make custom checks resolvable by DQX itself.

    DQX resolves function names through its check_funcs module. Its table storage
    (DQEngine.save_checks -> DataFrameConverter.to_dataframe) validates checks *without* the
    custom_check_functions dictionary, so unregistered custom checks could not be saved to the DQX checks
    table. Exposing them on check_funcs fixes save, load and apply alike. Built-ins are never overridden.
    Returns the names that were registered.
    """
    from databricks.labs.dqx import check_funcs

    added = []
    for name, fn in (functions or CORE_CUSTOM_CHECKS).items():
        if not hasattr(check_funcs, name):
            setattr(check_funcs, name, fn)
            added.append(name)
    return added
