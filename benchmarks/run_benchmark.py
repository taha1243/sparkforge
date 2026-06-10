"""
Benchmark pandas vs. PySpark on the BOM transformation pipeline at multiple scales.

Runs both engines on the same CSV inputs and writes a Markdown + CSV results table.

Usage:
    py -3 benchmarks/run_benchmark.py                       # all scales
    py -3 benchmarks/run_benchmark.py --scales 10k 100k     # subset
    py -3 benchmarks/run_benchmark.py --pandas-only         # skip Spark
"""
from __future__ import annotations

import argparse
import csv
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

DATA_DIR = ROOT / "data" / "synthetic"
RESULTS_DIR = ROOT / "benchmarks" / "results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)

SCALE_LABELS = ["10k", "100k", "1M"]


@dataclass
class BenchmarkResult:
    scale: str
    n_rows: int
    pandas_read_s: float
    pandas_transform_s: float
    pandas_total_s: float
    spark_read_s: Optional[float] = None
    spark_transform_s: Optional[float] = None
    spark_total_s: Optional[float] = None
    spark_available: bool = False
    output_rows_pandas: int = 0
    output_rows_spark: int = 0


def _label_to_n(label: str) -> int:
    if label.endswith("M"):
        return int(label[:-1]) * 1_000_000
    if label.endswith("k"):
        return int(label[:-1]) * 1_000
    return int(label)


def run_pandas(csv_path: Path, label: str) -> tuple[float, float, float, int]:
    import pandas as pd
    from sparkforge.transforms.pandas_pipeline import transform

    t0 = time.perf_counter()
    df = pd.read_csv(csv_path, dtype=str)
    df["nominal_size_in"] = pd.to_numeric(df["nominal_size_in"], errors="coerce")
    df["confidence"] = pd.to_numeric(df["confidence"], errors="coerce")
    t_read = time.perf_counter() - t0

    t1 = time.perf_counter()
    out = transform(df)
    t_transform = time.perf_counter() - t1

    n_out = len(out)
    total = t_read + t_transform
    print(f"  [pandas  {label}] read={t_read:.2f}s  transform={t_transform:.2f}s  "
          f"total={total:.2f}s  rows_out={n_out:,}")
    return t_read, t_transform, total, n_out


def run_spark(csv_path: Path, label: str, spark) -> tuple[float, float, float, int]:
    from sparkforge.transforms.spark_pipeline import transform

    t0 = time.perf_counter()
    df = spark.read.csv(str(csv_path), header=True, inferSchema=True)
    df.cache()
    df.count()  # materialise read
    t_read = time.perf_counter() - t0

    t1 = time.perf_counter()
    out = transform(df)
    n_out = out.count()  # force full evaluation
    t_transform = time.perf_counter() - t1

    total = t_read + t_transform
    print(f"  [spark   {label}] read={t_read:.2f}s  transform={t_transform:.2f}s  "
          f"total={total:.2f}s  rows_out={n_out:,}")
    df.unpersist()
    return t_read, t_transform, total, n_out


def _md_table(results: list[BenchmarkResult]) -> str:
    lines = [
        "| Scale | Rows | pandas read | pandas transform | **pandas total** "
        "| Spark read | Spark transform | **Spark total** | Spark speedup |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in results:
        if r.spark_available and r.spark_total_s:
            speedup = r.pandas_total_s / r.spark_total_s
            spark_cols = (
                f"{r.spark_read_s:.2f}s | "
                f"{r.spark_transform_s:.2f}s | "
                f"**{r.spark_total_s:.2f}s** | "
                f"{'%.2fx' % speedup if speedup >= 1 else '(slower: startup overhead)'}"
            )
        else:
            spark_cols = "n/a | n/a | n/a | n/a"

        lines.append(
            f"| {r.scale} | {r.n_rows:,} "
            f"| {r.pandas_read_s:.2f}s "
            f"| {r.pandas_transform_s:.2f}s "
            f"| **{r.pandas_total_s:.2f}s** "
            f"| {spark_cols} |"
        )
    return "\n".join(lines)


def _csv_results(results: list[BenchmarkResult], path: Path) -> None:
    fields = [
        "scale", "n_rows",
        "pandas_read_s", "pandas_transform_s", "pandas_total_s",
        "spark_read_s", "spark_transform_s", "spark_total_s",
        "output_rows_pandas", "output_rows_spark",
    ]
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for r in results:
            w.writerow({f: getattr(r, f, "") for f in fields})


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scales", nargs="+", default=SCALE_LABELS,
                        choices=SCALE_LABELS, metavar="SCALE")
    parser.add_argument("--pandas-only", action="store_true")
    parser.add_argument("--warmup", action="store_true",
                        help="Run a dummy Spark job first to amortise JVM startup")
    args = parser.parse_args()

    # Check which CSV files exist; generate missing ones
    for label in args.scales:
        csv_path = DATA_DIR / f"bom_{label}.csv"
        if not csv_path.exists():
            print(f"Dataset {label} not found — generating...")
            import subprocess
            n = _label_to_n(label)
            subprocess.run(
                [sys.executable, str(DATA_DIR / "gen_dataset.py"), "--sizes", str(n)],
                check=True,
            )

    # Initialise Spark (shared session across all scales)
    spark = None
    spark_available = False
    if not args.pandas_only:
        try:
            from sparkforge.transforms.spark_pipeline import _get_or_create_session
            print("Starting Spark session...")
            spark = _get_or_create_session()
            spark.sparkContext.setLogLevel("ERROR")
            if args.warmup:
                print("  Warmup run...")
                warmup_path = DATA_DIR / f"bom_{args.scales[0]}.csv"
                _ = spark.read.csv(str(warmup_path), header=True).count()
            spark_available = True
            print("  Spark ready.\n")
        except Exception as e:
            print(f"  Spark unavailable ({e}); running pandas only.\n")

    results: list[BenchmarkResult] = []

    for label in args.scales:
        csv_path = DATA_DIR / f"bom_{label}.csv"
        n = _label_to_n(label)
        print(f"--- {label} ({n:,} rows) ---")

        p_read, p_tx, p_total, p_out = run_pandas(csv_path, label)
        result = BenchmarkResult(
            scale=label,
            n_rows=n,
            pandas_read_s=round(p_read, 3),
            pandas_transform_s=round(p_tx, 3),
            pandas_total_s=round(p_total, 3),
            output_rows_pandas=p_out,
            spark_available=spark_available,
        )

        if spark_available and spark:
            s_read, s_tx, s_total, s_out = run_spark(csv_path, label, spark)
            result.spark_read_s = round(s_read, 3)
            result.spark_transform_s = round(s_tx, 3)
            result.spark_total_s = round(s_total, 3)
            result.output_rows_spark = s_out

        results.append(result)
        print()

    if spark:
        spark.stop()

    # Write outputs
    csv_out = RESULTS_DIR / "benchmark_results.csv"
    md_out = RESULTS_DIR / "benchmark_results.md"

    _csv_results(results, csv_out)
    md_table = _md_table(results)
    md_out.write_text(md_table, encoding="utf-8")

    print("=" * 60)
    print("RESULTS")
    print("=" * 60)
    print(md_table)
    print(f"\nCSV saved: {csv_out}")
    print(f"Markdown saved: {md_out}")


if __name__ == "__main__":
    main()
