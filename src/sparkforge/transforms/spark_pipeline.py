"""
PySpark transformation pipeline — mirrors pandas_pipeline.py exactly.

Same input schema, same output columns, same business logic.
Designed to run locally (local[*]) or on Databricks / Fabric Spark.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, FloatType, IntegerType, StringType

from sparkforge.schema import UNIT_WEIGHT_KG


def _get_or_create_session(app_name: str = "sparkforge-benchmark") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


# ── UDFs ─────────────────────────────────────────────────────────────────────

def _make_parse_qty_udf():
    import re as _re
    _OCR_O = _re.compile(r"\bO\b")
    _OCR_L = _re.compile(r"\bl\b")
    _SPLIT = _re.compile(r"^(\d+(?:\.\d+)?)\s*([A-Z]+)?$", _re.IGNORECASE)

    def _parse(raw):
        if not raw:
            return None
        s = _OCR_O.sub("0", raw.strip().upper())
        s = _OCR_L.sub("1", s)
        m = _SPLIT.match(s)
        return float(m.group(1)) if m else None

    from pyspark.sql.functions import udf
    return udf(_parse, DoubleType())


def _make_parse_unit_udf():
    import re as _re
    _OCR_O = _re.compile(r"\bO\b")
    _OCR_L = _re.compile(r"\bl\b")
    _SPLIT = _re.compile(r"^(\d+(?:\.\d+)?)\s*([A-Z]+)?$", _re.IGNORECASE)

    def _parse(raw):
        if not raw:
            return None
        s = _OCR_O.sub("0", raw.strip().upper())
        s = _OCR_L.sub("1", s)
        m = _SPLIT.match(s)
        return m.group(2) if m else None

    from pyspark.sql.functions import udf
    return udf(_parse, StringType())


def _make_clean_desc_udf():
    import re as _re
    _NOISE = _re.compile(r"[^\w\s.\-/\"]")

    def _clean(desc):
        return _NOISE.sub("", desc).strip() if desc else desc

    from pyspark.sql.functions import udf
    return udf(_clean, StringType())


def _make_size_class_udf():
    def _classify(size):
        if size is None:
            return "unknown"
        if size < 2.0:
            return "small"
        if size <= 6.0:
            return "medium"
        return "large"

    from pyspark.sql.functions import udf
    return udf(_classify, StringType())


def _build_weight_map_expr(prefix_col: str) -> F.Column:
    """Build a CASE WHEN expression for the unit weight lookup."""
    expr = F.lit(None).cast(DoubleType())
    for prefix, weight in UNIT_WEIGHT_KG.items():
        expr = F.when(F.col(prefix_col) == prefix, F.lit(weight)).otherwise(expr)
    return expr


# ── main pipeline ─────────────────────────────────────────────────────────────

def transform(df: DataFrame) -> DataFrame:
    parse_qty = _make_parse_qty_udf()
    parse_unit = _make_parse_unit_udf()
    clean_desc = _make_clean_desc_udf()
    size_class = _make_size_class_udf()

    commodity_prefix = F.concat_ws(
        "-",
        F.split(F.col("commodity_code"), "-")[0],
        F.split(F.col("commodity_code"), "-")[1],
    )

    qty = parse_qty(F.col("quantity_raw"))
    unit_weight = _build_weight_map_expr("commodity_prefix")

    return (
        df
        .withColumn("category", F.upper(F.trim(F.col("category"))))
        .withColumn("material_class", F.upper(F.trim(F.col("material_class"))))
        .withColumn("description_clean", clean_desc(F.col("description")))
        .withColumn("nominal_size_in", F.col("nominal_size_in").cast(DoubleType()))
        .withColumn("quantity", qty)
        .withColumn("unit", parse_unit(F.col("quantity_raw")))
        .withColumn("commodity_prefix", commodity_prefix)
        .withColumn("unit_weight_kg", unit_weight)
        .withColumn(
            "total_weight_kg",
            F.when(F.col("quantity").isNotNull() & F.col("unit_weight_kg").isNotNull(),
                   F.col("quantity") * F.col("unit_weight_kg"))
        )
        .withColumn("is_high_confidence",
                    F.col("confidence").cast(DoubleType()) >= 0.90)
        .withColumn("size_class", size_class(F.col("nominal_size_in")))
        .select(
            "row_id", "drawing_id", "category", "part_number",
            "description_clean", "commodity_code", "material_class",
            "nominal_size_in", "quantity", "unit", "total_weight_kg",
            "is_high_confidence", "size_class", "commodity_prefix",
            "page_number", "extracted_at",
        )
    )


def run(input_path: Path, spark: SparkSession | None = None) -> DataFrame:
    if spark is None:
        spark = _get_or_create_session()
    df = spark.read.csv(str(input_path), header=True, inferSchema=True)
    return transform(df)
