| Scale | Rows | pandas read | pandas transform | **pandas total** | Spark read | Spark transform | **Spark total** | Spark speedup |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 10k | 10,000 | 0.12s | 0.32s | **0.45s** | 2.82s | 3.06s | **5.88s** | (slower — startup overhead) |
| 100k | 100,000 | 0.61s | 1.68s | **2.29s** | 2.43s | 0.92s | **3.35s** | (slower — startup overhead) |
| 1M | 1,000,000 | 4.55s | 13.37s | **17.92s** | 4.94s | 0.58s | **5.53s** | 3.24x |