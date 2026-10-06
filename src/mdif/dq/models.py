"""DQ rule models; columns match dq.rule_definition and dq.rule_mapping (V003)."""

from __future__ import annotations

import csv
import io
from datetime import date
from importlib import resources
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from mdif.config.enums import Criticality

DIMENSIONS = {"Completeness", "Validity", "Uniqueness", "Integrity", "Timeliness", "Consistency"}


class RuleDefinition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rule_code: str
    rule_name: str
    rule_type: str
    dq_dimension: str
    check_function: str
    default_criticality: Criticality = Criticality.ERROR
    description: str | None = None
    is_custom: bool = False
    pack: str = "core"
    is_active: bool = True
    approved_by: str | None = None
    effective_from: date | None = None
    effective_to: date | None = None

    @field_validator("dq_dimension")
    @classmethod
    def _v_dim(cls, v: str) -> str:
        if v not in DIMENSIONS:
            raise ValueError(f"dq_dimension '{v}' must be one of {sorted(DIMENSIONS)}")
        return v


class RuleMapping(BaseModel):
    model_config = ConfigDict(extra="forbid")

    project_code: str
    mapping_id: str | None = None        # default <dataset_id>__<check_name>
    dataset_id: str
    rule_code: str
    check_name: str
    criticality: Criticality = Criticality.ERROR
    column_name: str | None = None
    check_columns: list[str] = Field(default_factory=list)
    allowed_values: list[str] = Field(default_factory=list)
    lookup_table: str | None = None
    lookup_columns: list[str] = Field(default_factory=list)
    min_value: float | None = None
    max_value: float | None = None
    regex_pattern: str | None = None
    regex_negate: bool = False
    sql_expression: str | None = None
    check_args: dict[str, Any] | None = None
    row_filter: str | None = None
    is_active: bool = True

    @model_validator(mode="after")
    def _default_id(self) -> RuleMapping:
        if not self.mapping_id:
            object.__setattr__(self, "mapping_id", f"{self.dataset_id}__{self.check_name}")
        return self


def load_rule_seed(package: str = "mdif.dq.seeds", filename: str = "rule_definitions.csv") -> list[RuleDefinition]:
    text = resources.files(package).joinpath(filename).read_text(encoding="utf-8")
    return parse_rule_csv(text)


def parse_rule_csv(text: str) -> list[RuleDefinition]:
    out = []
    for row in csv.DictReader(io.StringIO(text)):
        clean = {k: (v if v != "" else None) for k, v in row.items()}
        for b in ("is_custom", "is_active"):
            if clean.get(b) is not None:
                clean[b] = str(clean[b]).strip().lower() == "true"
        out.append(RuleDefinition(**{k: v for k, v in clean.items() if v is not None}))
    return out
