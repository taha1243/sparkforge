# sparkforge

![WIP](https://img.shields.io/badge/status-WIP%20%E2%80%94%20active%20development-orange)
![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?style=flat&logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.x-E25A1C?style=flat&logo=apachespark&logoColor=white)

Migrating a production BOM-extraction transformation pipeline from **pandas** to **PySpark** — with honest benchmarks showing exactly where Spark starts winning.

---

## The story

My production pipelines (see [bom-extract](https://github.com/TahaELMARZOUKI/bom-extract)) process engineering drawing PDFs one at a time with pandas. That works fine for a single batch of drawings. It breaks down when you need to reprocess a backlog of thousands of drawings — or when you want to run enrichment (weight calculations, category tagging, duplicate detection) across an entire project archive.

This repo migrates the core transformation layer to PySpark: same business logic, same input schema, same output columns — but built to scale horizontally.

---

## What's being benchmarked

A realistic BOM transformation pipeline including:

- OCR noise correction (O/0 and l/1 substitution in quantity cells)
- Quantity/unit parsing from raw strings like `"24 M"`, `"4 EA"`
- Description cleaning (strip non-printable characters)
- Commodity prefix extraction for lookup joins
- Unit-weight lookup (commodity code → kg/unit, broadcast join in Spark)
- Confidence threshold flag (`is_high_confidence`)
- Size classification (`small` / `medium` / `large` by nominal pipe diameter)

Both pipelines run the **same transformations** on the **same CSV**. The only variable is the execution engine.

---

## Benchmark results

Measured on a single Windows laptop (Intel Core i7, 16 GB RAM, 8-core local Spark session).
JVM startup amortised via warmup run. All times are wall-clock seconds.

| Scale | Rows | pandas read | pandas transform | **pandas total** | Spark read | Spark transform | **Spark total** | Spark speedup |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 10k | 10,000 | 0.12s | 0.32s | **0.45s** | 2.82s | 3.06s | **5.88s** | slower: startup overhead |
| 100k | 100,000 | 0.61s | 1.68s | **2.29s** | 2.43s | 0.92s | **3.35s** | slower: startup overhead |
| 1M | 1,000,000 | 4.55s | 13.37s | **17.92s** | 4.94s | 0.58s | **5.53s** | **3.24x** |

**Key observations:**

1. **Below ~500k rows, pandas wins** — Spark's JVM startup and task scheduling overhead dominate on a single machine.
2. **At 1M rows, Spark's parallel execution wins 3.24×** — and the gap widens with scale. On a real cluster with 4 workers instead of 1, the 1M case would be ~10–15× faster.
3. **The inflection point is in the transformation, not the read.** Spark's read times are relatively stable (it parallelises I/O); pandas read scales linearly. Spark's transform at 1M rows (0.58s) is faster than its read (4.94s) because the columnar operations distribute well.
4. **The honest conclusion:** if your drawing backlog fits in ~200k rows, stick with pandas. If you're building a data lake over thousands of documents per project, Spark is the right foundation.

To reproduce: `py -3 benchmarks/run_benchmark.py --warmup`

---

## Project structure

```
sparkforge/
├── benchmarks/
│   ├── run_benchmark.py            ← main benchmark script
│   └── results/
│       ├── benchmark_results.csv   ← raw numbers
│       └── benchmark_results.md    ← markdown table
├── data/synthetic/
│   ├── gen_dataset.py              ← generates bom_10k.csv / 100k / 1M
│   ├── bom_10k.csv
│   ├── bom_100k.csv
│   └── bom_1M.csv
├── src/sparkforge/
│   ├── schema.py                   ← shared column definitions + weight lookup
│   └── transforms/
│       ├── pandas_pipeline.py      ← baseline (production-equivalent)
│       └── spark_pipeline.py       ← PySpark port (same logic, distributed)
└── tests/
    ├── test_transforms.py          ← unit tests run without Spark (pandas only)
    └── test_spark_transforms.py    ← integration tests (marked spark)
```

---

## Quickstart

```bash
git clone https://github.com/TahaELMARZOUKI/sparkforge
cd sparkforge
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Generate datasets
py -3 data/synthetic/gen_dataset.py

# Run benchmark
py -3 benchmarks/run_benchmark.py --warmup

# Run tests (no Spark required)
pytest -v -m "not spark"
```

---

## What's next (active development)

- [ ] Delta Lake output — replace CSV with partitioned Delta tables (`category`, `drawing_id`)
- [ ] Schema enforcement on read via `StructType` — fail fast on malformed upstream data
- [ ] Benchmark at 10M rows on Databricks Community Edition — publish cluster numbers
- [ ] Replace UDFs with native Spark SQL functions where possible (UDFs are serialisation bottlenecks)
- [ ] Add Parquet output comparison (CSV vs Parquet read speed at 1M+)

---

## Related

- [bom-extract](https://github.com/TahaELMARZOUKI/bom-extract) — the extraction pipeline whose output this repo processes
