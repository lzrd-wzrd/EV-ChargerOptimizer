## Files

- `benchmark.py` - Runs jobs and records execution times
- `visualize_benchmarks.py` - Makes charts
- `./output/BenchmarkResults.txt` - Benchmark output (cleared each run)

## How to Use

### 1. Run the benchmarks

```bash
python3 benchmark.py
```

this will
- Run each Spark job (dcfc_mapjson, dcfc_rec_map)
- Record execution times in `./output/BenchmarkResults.txt`
- Check file sizes on HDFS
- Compare Parquet vs CSV storage
- Record sys info (OS, nodes, etc)
it may take a little while

### 2. Make the charts

```bash
python3 visualize_benchmarks.py
```

This creates:
- `./output/benchmark_chart.png` - Bar chart of execution times
- `./output/benchmark_summary.txt` - Text summary for slides
