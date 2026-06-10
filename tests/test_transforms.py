"""
Unit tests for the transformation logic — no Spark required.

All functions tested here are pure Python helpers extracted from the pipelines,
so the test suite runs fast in CI without a JVM.
"""
import pandas as pd
import pytest

from sparkforge.transforms.pandas_pipeline import (
    _clean_description,
    _commodity_prefix,
    _fix_ocr,
    _parse_quantity,
    _size_class,
    transform,
)
from sparkforge.schema import UNIT_WEIGHT_KG


# ── OCR correction ────────────────────────────────────────────────────────────

@pytest.mark.parametrize("raw,expected", [
    ("24 M", "24 M"),
    ("l0 EA", "10 EA"),   # l → 1
    ("O EA", "0 EA"),     # O → 0
    ("lOO M", "100 M"),   # both
    ("", ""),
])
def test_fix_ocr(raw, expected):
    assert _fix_ocr(raw) == expected


# ── Quantity parsing ──────────────────────────────────────────────────────────

@pytest.mark.parametrize("raw,qty,unit", [
    ("24 M", 24.0, "M"),
    ("4 EA", 4.0, "EA"),
    ("3.5 M", 3.5, "M"),
    ("100", 100.0, None),
    ("l0 EA", 10.0, "EA"),  # OCR noise corrected
    ("", None, None),
    (None, None, None),
])
def test_parse_quantity(raw, qty, unit):
    q, u = _parse_quantity(raw)
    assert q == qty
    assert u == unit


# ── Size classification ───────────────────────────────────────────────────────

@pytest.mark.parametrize("size,expected", [
    (0.5, "small"),
    (1.0, "small"),
    (1.99, "small"),
    (2.0, "medium"),
    (4.0, "medium"),
    (6.0, "medium"),
    (6.01, "large"),
    (12.0, "large"),
])
def test_size_class(size, expected):
    assert _size_class(size) == expected


# ── Commodity prefix extraction ───────────────────────────────────────────────

@pytest.mark.parametrize("code,expected", [
    ("CS-PP-0600", "CS-PP"),
    ("VL-BV-0300-150", "VL-BV"),
    ("SP-UB-0600", "SP-UB"),
    ("UNKNOWN", "UNKNOWN"),
    ("", ""),
])
def test_commodity_prefix(code, expected):
    assert _commodity_prefix(code) == expected


# ── Description cleaning ──────────────────────────────────────────────────────

def test_clean_description_strips_noise():
    assert _clean_description('6" SCH 40 CS PIPE\x00') == '6" SCH 40 CS PIPE'


def test_clean_description_preserves_valid_chars():
    desc = '6" LR 90 ELBOW ASTM A106 GR.B'
    assert _clean_description(desc) == desc


# ── Full pandas transform ────────────────────────────────────────────────────

@pytest.fixture()
def sample_df():
    return pd.DataFrame([
        {
            "row_id": "R00000001",
            "drawing_id": "DWG-0001",
            "category": "pipe",
            "part_number": "CS-PP-0600-1234",
            "description": '6" SCH 40 CS PIPE',
            "commodity_code": "CS-PP-0600",
            "quantity_raw": "24 M",
            "unit_raw": "",
            "material_class": "cs",
            "schedule": "SCH 40",
            "nominal_size_in": "6.0",
            "supplier_code": "SUP-A",
            "confidence": "0.95",
            "page_number": "1",
            "extracted_at": "2024-01-01T08:00:00+00:00",
        },
        {
            "row_id": "R00000002",
            "drawing_id": "DWG-0001",
            "category": "fittings",
            "part_number": "CS-EL-0600-5678",
            "description": '6" LR 90 ELBOW',
            "commodity_code": "CS-EL-0600",
            "quantity_raw": "l0 EA",  # OCR noise: l → 1
            "unit_raw": "",
            "material_class": "cs",
            "schedule": "SCH 40",
            "nominal_size_in": "6.0",
            "supplier_code": "",
            "confidence": "0.85",
            "page_number": "1",
            "extracted_at": "2024-01-01T08:00:30+00:00",
        },
    ])


def test_transform_output_row_count(sample_df):
    sample_df["nominal_size_in"] = pd.to_numeric(sample_df["nominal_size_in"])
    sample_df["confidence"] = pd.to_numeric(sample_df["confidence"])
    out = transform(sample_df)
    assert len(out) == 2


def test_transform_normalises_category(sample_df):
    sample_df["nominal_size_in"] = pd.to_numeric(sample_df["nominal_size_in"])
    sample_df["confidence"] = pd.to_numeric(sample_df["confidence"])
    out = transform(sample_df)
    assert out["category"].iloc[0] == "PIPE"
    assert out["category"].iloc[1] == "FITTINGS"


def test_transform_ocr_corrected_quantity(sample_df):
    sample_df["nominal_size_in"] = pd.to_numeric(sample_df["nominal_size_in"])
    sample_df["confidence"] = pd.to_numeric(sample_df["confidence"])
    out = transform(sample_df)
    assert out["quantity"].iloc[1] == 10.0  # "l0" → 10
    assert out["unit"].iloc[1] == "EA"


def test_transform_confidence_flag(sample_df):
    sample_df["nominal_size_in"] = pd.to_numeric(sample_df["nominal_size_in"])
    sample_df["confidence"] = pd.to_numeric(sample_df["confidence"])
    out = transform(sample_df)
    assert out["is_high_confidence"].iloc[0] == True   # 0.95 >= 0.90
    assert out["is_high_confidence"].iloc[1] == False  # 0.85 < 0.90


def test_transform_size_class(sample_df):
    sample_df["nominal_size_in"] = pd.to_numeric(sample_df["nominal_size_in"])
    sample_df["confidence"] = pd.to_numeric(sample_df["confidence"])
    out = transform(sample_df)
    assert out["size_class"].iloc[0] == "medium"  # 6.0 in


def test_transform_weight_lookup(sample_df):
    sample_df["nominal_size_in"] = pd.to_numeric(sample_df["nominal_size_in"])
    sample_df["confidence"] = pd.to_numeric(sample_df["confidence"])
    out = transform(sample_df)
    expected = 24.0 * UNIT_WEIGHT_KG["CS-PP"]
    assert abs(out["total_weight_kg"].iloc[0] - expected) < 0.01


def test_transform_unknown_commodity_weight(sample_df):
    sample_df["nominal_size_in"] = pd.to_numeric(sample_df["nominal_size_in"])
    sample_df["confidence"] = pd.to_numeric(sample_df["confidence"])
    sample_df.loc[0, "commodity_code"] = "XX-ZZ-9999"
    out = transform(sample_df)
    # Unknown prefix → weight 0 → pipeline returns None stored as NaN in float column
    val = out["total_weight_kg"].iloc[0]
    assert pd.isna(val) or val == 0
