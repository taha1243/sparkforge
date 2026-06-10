"""
Pandas transformation pipeline.

Input:  raw BOM CSV (schema.INPUT_COLS)
Output: transformed DataFrame (schema.OUTPUT_COLS)

This is the baseline implementation — the logic that ran in production on
per-drawing batches. The Spark pipeline mirrors every transformation so
benchmarks are apples-to-apples.
"""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from sparkforge.schema import UNIT_WEIGHT_KG

_NOISE_CHARS = re.compile(r"[^\w\s.\-/\"]")
_QTY_SPLIT = re.compile(r"^(\d+(?:\.\d+)?)\s*([A-Z]+)?$", re.IGNORECASE)


# ── helpers ──────────────────────────────────────────────────────────────────

def _fix_ocr(s: str) -> str:
    """Fix OCR confusions (l→1, O→0) in the numeric token of a quantity cell.

    Operates character-by-character on the leading numeric token only, so
    unit suffixes like 'EA' or 'M' are never touched.
    """
    if not s:
        return s
    parts = s.strip().split(None, 1)
    token = parts[0].replace("l", "1").replace("O", "0")
    rest = (" " + parts[1]) if len(parts) > 1 else ""
    return token + rest


def _parse_quantity(raw: str) -> tuple[float | None, str | None]:
    """Return (quantity_float, unit) from a raw cell like '24 M' or 'l0 EA'."""
    if not raw or not raw.strip():
        return None, None
    cleaned = _fix_ocr(raw.strip()).upper()
    m = _QTY_SPLIT.match(cleaned)
    if m:
        return float(m.group(1)), m.group(2)
    return None, None


def _commodity_prefix(code: str) -> str:
    parts = (code or "").split("-")
    return "-".join(parts[:2]) if len(parts) >= 2 else code


def _size_class(size: float) -> str:
    if size < 2.0:
        return "small"
    if size <= 6.0:
        return "medium"
    return "large"


def _clean_description(desc: str) -> str:
    return _NOISE_CHARS.sub("", desc).strip()


# ── main pipeline ─────────────────────────────────────────────────────────────

def transform(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()

    out["row_id"] = df["row_id"]
    out["drawing_id"] = df["drawing_id"]
    out["category"] = df["category"].str.strip().str.upper()
    out["part_number"] = df["part_number"]
    out["description_clean"] = df["description"].apply(_clean_description)
    out["commodity_code"] = df["commodity_code"]
    out["material_class"] = df["material_class"].str.strip().str.upper()
    out["nominal_size_in"] = pd.to_numeric(df["nominal_size_in"], errors="coerce")

    parsed = df["quantity_raw"].apply(_parse_quantity)
    out["quantity"] = parsed.apply(lambda t: t[0])
    out["unit"] = parsed.apply(lambda t: t[1])

    # unit weight lookup via commodity prefix
    out["commodity_prefix"] = df["commodity_code"].apply(_commodity_prefix)
    out["total_weight_kg"] = out.apply(
        lambda r: (r["quantity"] or 0) * UNIT_WEIGHT_KG.get(r["commodity_prefix"], 0) or None,
        axis=1,
    )

    out["is_high_confidence"] = pd.to_numeric(df["confidence"], errors="coerce") >= 0.90
    out["size_class"] = out["nominal_size_in"].apply(
        lambda s: _size_class(s) if pd.notna(s) else "unknown"
    )
    out["page_number"] = df["page_number"]
    out["extracted_at"] = df["extracted_at"]

    return out


def run(input_path: Path) -> pd.DataFrame:
    df = pd.read_csv(input_path, dtype=str)
    df["nominal_size_in"] = pd.to_numeric(df["nominal_size_in"], errors="coerce")
    df["confidence"] = pd.to_numeric(df["confidence"], errors="coerce")
    return transform(df)
