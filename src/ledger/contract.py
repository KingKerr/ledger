from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel

CONTRACTS_DIR = Path(__file__).resolve().parents[2] / "contracts"


class Column(BaseModel):
    type: Literal["string", "int", "double", "date"] = "string"
    nullable: bool = True
    allowed: list[str] | None = None
    pattern: str | None = None
    min: float | None = None
    max: float | None = None


class Rule(BaseModel):
    name: str
    expr: str


class Contract(BaseModel):
    source: str
    version: int
    freshness_hours: int
    primary_key: list[str]
    columns: dict[str, Column]
    rules: list[Rule] = []


def load_contract(source: str, root: Path = CONTRACTS_DIR) -> Contract:
    return Contract(**yaml.safe_load((root / f"{source}.yaml").read_text()))