from datetime import date, datetime

import pytest

from mdif.utils.sql import qualify, quote_ident, render_template, split_statements, sql_literal


def test_quote_ident_escapes_backticks():
    assert quote_ident("a`b") == "`a``b`"
    assert qualify("cat", "ctl", "dataset") == "`cat`.`ctl`.`dataset`"
    with pytest.raises(ValueError):
        quote_ident("")


@pytest.mark.parametrize("value,expected", [
    (None, "NULL"),
    (True, "true"),
    (3, "3"),
    (1.5, "1.5"),
    ("O'Brien", "'O\\'Brien'"),
    ("back\\slash", "'back\\\\slash'"),
    (datetime(2026, 10, 5, 9, 30), "TIMESTAMP '2026-10-05 09:30:00'"),
    (date(2026, 10, 5), "DATE '2026-10-05'"),
    (["a", "b"], "array('a', 'b')"),
    ({"b": 1, "a": 2}, "'{\"a\": 2, \"b\": 1}'"),
])
def test_sql_literal(value, expected):
    assert sql_literal(value) == expected


def test_sql_literal_typed_null_and_array():
    assert sql_literal(None, "STRING") == "CAST(NULL AS STRING)"
    assert sql_literal([], "ARRAY<STRING>") == "CAST(array() AS ARRAY<STRING>)"


def test_injection_attempt_stays_inside_the_literal():
    evil = "x'; DROP TABLE t; --"
    lit = sql_literal(evil)
    assert lit == "'x\\'; DROP TABLE t; --'"
    assert split_statements(f"SELECT {lit}") == [f"SELECT {lit}"]


def test_render_template_rejects_unknown_vars():
    assert render_template("SELECT * FROM ${ctl}.t", {"ctl": "`c`.`ctl`"}) == "SELECT * FROM `c`.`ctl`.t"
    with pytest.raises(KeyError):
        render_template("SELECT ${nope}", {})


def test_split_statements_respects_quotes_and_comments():
    script = """
    -- a comment; with semicolon
    CREATE TABLE a (x STRING COMMENT 'a;b');
    /* block; comment */
    INSERT INTO a VALUES ('it\\'s; fine');
    SELECT `weird;col` FROM a
    """
    stmts = split_statements(script)
    assert len(stmts) == 3
    assert stmts[0].startswith("CREATE TABLE a")
    assert "'a;b'" in stmts[0]
    assert "it\\'s; fine" in stmts[1]
    assert stmts[2] == "SELECT `weird;col` FROM a"
