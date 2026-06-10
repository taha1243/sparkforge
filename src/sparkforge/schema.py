"""
Shared domain schema for BOM rows.

Both the pandas and Spark pipelines use the same logical column set so
benchmark results are strictly comparable — same input, same output, different engine.
"""

# Raw input columns (as they arrive from an extraction pipeline like bom-extract)
INPUT_COLS = [
    "row_id",           # str  — unique row identifier
    "drawing_id",       # str  — source drawing / batch identifier
    "category",         # str  — PIPE | FITTINGS | SUPPORTS | VALVES | INSTRUMENTATION
    "part_number",      # str  — part / tag number
    "description",      # str  — full part description (may contain noise)
    "commodity_code",   # str  — commodity code (e.g. CS-PP-0600)
    "quantity_raw",     # str  — raw quantity cell (e.g. "24 M", "4 EA", "l0 EA")
    "unit_raw",         # str  — explicit unit if already separated, else ""
    "material_class",   # str  — CS | SS | GI | PVC | HDPE
    "schedule",         # str  — SCH 40 | SCH 80 | SCH 10S | …
    "nominal_size_in",  # float — nominal pipe size in inches (e.g. 6.0, 4.0, 2.0)
    "supplier_code",    # str  — optional supplier reference
    "confidence",       # float — ADI confidence score 0–1
    "page_number",      # int  — source page in drawing PDF
    "extracted_at",     # str  — ISO-8601 timestamp of extraction
]

# Output columns produced by the transformation pipeline
OUTPUT_COLS = [
    "row_id",
    "drawing_id",
    "category",
    "part_number",
    "description_clean",    # description with noise stripped
    "commodity_code",
    "material_class",
    "nominal_size_in",
    "quantity",             # float — parsed and corrected
    "unit",                 # str   — normalised unit
    "total_weight_kg",      # float — quantity × unit_weight_kg lookup (nullable)
    "is_high_confidence",   # bool  — confidence >= 0.90
    "size_class",           # str   — small (<2") | medium (2–6") | large (>6")
    "commodity_prefix",     # str   — first two segments of commodity_code
    "page_number",
    "extracted_at",
]

# Commodity code → approximate unit weight (kg) for common pipe commodities
UNIT_WEIGHT_KG: dict[str, float] = {
    "CS-PP": 2.50,   # carbon steel pipe, per metre (~6" sch40)
    "SS-PP": 2.20,
    "CS-EL": 1.80,   # CS elbow
    "SS-EL": 1.60,
    "CS-TE": 2.40,   # CS tee
    "SS-TE": 2.10,
    "CS-RE": 1.20,   # CS reducer
    "VL-BV": 8.50,   # ball valve
    "VL-CV": 6.20,   # check valve
    "SP-UB": 0.80,   # u-bolt support
    "SP-CL": 0.60,   # clamp support
    "SP-RD": 0.40,   # threaded rod
}
