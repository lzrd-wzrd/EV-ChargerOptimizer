#!/usr/bin/env python3

import re
import matplotlib.pyplot as plt
from pathlib import Path

def parse_results(filename='./output/BenchmarkResults.txt'):
    if not Path(filename).exists():
        print(f"Can't find {filename}")
        return []

    with open(filename, 'r') as f:
        content = f.read()

    # find benchmark sections
    pattern = r'BENCHMARK RESULTS - (\w+).*?Average time: ([\d.]+) seconds'
    matches = re.finditer(pattern, content, re.DOTALL)

    results = []
    for match in matches:
        results.append({
            'job': match.group(1),
            'time': float(match.group(2))
        })

    return results

def make_bar_chart(results):
    if not results:
        print("No data to plot")
        return

    jobs = [r['job'] for r in results]
    times = [r['time'] for r in results]

    plt.figure(figsize=(10, 6))
    plt.bar(jobs, times, color='blue')
    plt.xlabel('Job Name')
    plt.ylabel('Time (seconds)')
    plt.title('Spark Job Execution Times')
    plt.xticks(rotation=45)

    # add time labels on top of bars
    for i, v in enumerate(times):
        plt.text(i, v + 0.5, f'{v:.1f}s', ha='center')

    plt.tight_layout()
    plt.savefig('./output/benchmark_chart.png')
    print("Saved: ./output/benchmark_chart.png")

def write_simple_report(results):

    with open('./output/benchmark_summary.txt', 'w') as f:
        f.write("BENCHMARK RESULTS\n")
        f.write("="*50 + "\n\n")

        f.write("System Setup:\n")
        f.write("  Cluster: CSU Hadoop Cluster (carson/dorado)\n")
     #   f.write("  Machines: 1 master + N worker nodes\n")  # update with actual count
        f.write("  OS: Linux\n")
        f.write("  Dataset: Colorado DCFC stations\n\n")

        f.write("Execution Times:\n")
        for r in results:
            f.write(f"  {r['job']}: {r['time']:.2f} seconds\n")

        f.write("\n")

    print("Saved: ./output/benchmark_summary.txt")

if __name__ == "__main__":
    print("\nCreating benchmark visualizations...")

    Path('./output').mkdir(exist_ok=True)

    results = parse_results()

    if results:
        make_bar_chart(results)
        write_simple_report(results)
        print("\nDone!")
    else:
        print("No benchmark data found. Run benchmark.py first.")
