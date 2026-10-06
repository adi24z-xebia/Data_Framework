"""SQL helpers. Every identifier and literal the framework emits goes through here.

MOHESR built predicates by string concatenation (usp_build_source_query). mdif never does:
identifiers are backtick-quoted, literals are escaped and typed, templates only accept
known variables.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any

_TEMPLATE_VAR = re.compile(r"\$\{([a-zA-Z_][a-zA-Z0-9_]*)\}")


def quote_ident(name: str) -> str:
    """Backtick-quote one identifier part for Databricks SQL."""
    if name is None or str(name) == "":
        raise ValueError("identifier must be non-empty")
    return "`" + str(name).replace("`", "``") + "`"


def qualify(*parts: str) -> str:
    """Quote and join identifier parts: qualify('cat', 'meta', 'dataset') -> `cat`.`meta`.`dataset`."""
    return ".".join(quote_ident(p) for p in parts)


def sql_string(value: str) -> str:
    """Single-quoted Databricks SQL string literal (backslash and quote escaped)."""
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def sql_literal(value: Any, sql_type: str | None = None) -> str:
    """Render a Python value as a Databricks SQL literal, optionally CAST to sql_type.

    None -> NULL (typed when sql_type is given), bool -> true/false, numbers as-is,
    datetime -> TIMESTAMP literal, date -> DATE literal, list/tuple -> array(...),
    dict -> JSON string, Enum -> its value.
    """
    if isinstance(value, Enum):
        value = value.value

    if value is None:
        rendered = "NULL"
    elif isinstance(value, bool):
        rendered = "true" if value else "false"
    elif isinstance(value, (int, float, Decimal)):
        rendered = repr(value) if isinstance(value, float) else str(value)
    elif isinstance(value, datetime):
        rendered = "TIMESTAMP " + sql_string(value.isoformat(sep=" "))
    elif isinstance(value, date):
        rendered = "DATE " + sql_string(value.isoformat())
    elif isinstance(value, (list, tuple)):
        items = ", ".join(sql_literal(v) for v in value)   # the outer CAST types the elements
        rendered = f"array({items})"
    elif isinstance(value, Mapping):
        rendered = sql_string(json.dumps(value, sort_keys=True, default=str))
    else:
        rendered = sql_string(str(value))

    if sql_type:
        return f"CAST({rendered} AS {sql_type})"
    return rendered


def render_template(sql: str, variables: Mapping[str, str]) -> str:
    """Substitute ${name} placeholders. Unknown placeholders raise, so a typo never ships."""

    def _sub(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in variables:
            raise KeyError(f"template variable ${{{key}}} has no value")
        return variables[key]

    return _TEMPLATE_VAR.sub(_sub, sql)


def split_statements(script: str) -> list[str]:
    """Split a SQL script on ';' outside quotes, identifiers and comments.

    Line comments (--) and block comments are removed from the output so each statement
    can be sent to spark.sql or the Statement Execution API on its own.
    """
    statements: list[str] = []
    buf: list[str] = []
    i, n = 0, len(script)
    quote: str | None = None
    while i < n:
        ch = script[i]
        nxt = script[i + 1] if i + 1 < n else ""
        if quote:
            buf.append(ch)
            if ch == "\\" and quote in ("'", '"') and i + 1 < n:
                buf.append(script[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
            i += 1
            continue
        if ch == "-" and nxt == "-":
            while i < n and script[i] != "\n":
                i += 1
            continue
        if ch == "/" and nxt == "*":
            end = script.find("*/", i + 2)
            i = n if end == -1 else end + 2
            continue
        if ch in ("'", '"', "`"):
            quote = ch
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def values_rows(rows: Iterable[Mapping[str, Any]], columns: list[tuple[str, str]]) -> str:
    """Render rows as a typed SELECT ... UNION ALL SELECT ... block for MERGE sources."""
    selects = []
    for row in rows:
        cols = ", ".join(
            f"{sql_literal(row.get(name), sql_type)} AS {quote_ident(name)}" for name, sql_type in columns
        )
        selects.append(f"SELECT {cols}")
    if not selects:
        raise ValueError("values_rows needs at least one row")
    return "\nUNION ALL\n".join(selects)
