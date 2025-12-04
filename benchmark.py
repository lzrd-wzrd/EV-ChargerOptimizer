import subprocess
import time
import os
from datetime import datetime

def run_benchmark(job_name, num_runs=3, use_cluster=False):


    print(f"\n{'='*60}")
    print(f"Benchmarking: {job_name}")
    print(f"Running {num_runs} times..")
    print(f"{'='*60}\n")

    times = []

    for i in range(num_runs):
        print(f"Run {i+1}/{num_runs}...")

        start = time.time()

        #call run.sh script
        result = subprocess.run(
            ['bash', 'run.sh', job_name],
            capture_output=True,
            text=True
        )

        end = time.time()
        elapsed = end - start
        times.append(elapsed)

        print(f"  Took {elapsed:.2f} seconds")

        if result.returncode != 0:
            print(f"  WARNING: Job failed!")
            print(result.stderr[-500:])  # show last bit of error

        # wait between runs
        if i < num_runs - 1:
            time.sleep(3)

    # calculate
    avg_time = sum(times) / len(times)
    min_time = min(times)
    max_time = max(times)

    #write results to benchmark file
    with open('./output/BenchmarkResults.txt', 'a') as f:
        f.write(f"\n{'='*70}\n")
        f.write(f"BENCHMARK RESULTS - {job_name}\n")
        f.write(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"{'='*70}\n")
        f.write(f"Runs: {num_runs}\n")
        f.write(f"Average time: {avg_time:.2f} seconds\n")
        f.write(f"Min time: {min_time:.2f} seconds\n")
        f.write(f"Max time: {max_time:.2f} seconds\n")
        f.write(f"All times: {[f'{t:.2f}s' for t in times]}\n")
        f.write(f"{'='*70}\n\n")

    print(f"\nResults written to output/BenchmarkResults.txt")

    return {
        'job': job_name,
        'avg': avg_time,
        'min': min_time,
        'max': max_time,
        'times': times
    }

def check_file_sizes():
    print("\nChecking output data sizes...")

    # check if we can access hdfs
    try:
        result = subprocess.run(
            ['hdfs', 'dfs', '-du', '-s', '-h', '/chargewise'],
            capture_output=True,
            text=True,
            timeout=10
        )

        if result.returncode == 0:
            # parse the output
            lines = result.stdout.strip().split('\n')
            for line in lines:
                print(f"  {line}")

            with open('./output/BenchmarkResults.txt', 'a') as f:
                f.write("\nHDFS Storage Usage:\n")
                f.write(result.stdout)
                f.write("\n")
        else:
            print("  Couldn't access HDFS (might be running locally)")

    except Exception as e:
        print(f"  Can't check HDFS: {e}")

def compare_formats():
    print("\nComparing storage formats...")

    paths_to_check = [
        ('/chargewise/scarcity/parquet', 'Parquet'),
        ('/chargewise/scarcity/csv', 'CSV'),
    ]

    sizes = {}

    for path, format_name in paths_to_check:
        try:
            result = subprocess.run(
                ['hdfs', 'dfs', '-du', '-s', path],
                capture_output=True,
                text=True,
                timeout=10
            )

            if result.returncode == 0:
                # extract size (first number in output)
                size_bytes = int(result.stdout.split()[0])
                size_mb = size_bytes / (1024 * 1024)
                sizes[format_name] = size_mb
                print(f"  {format_name}: {size_mb:.2f} MB")

        except:
            pass

    if len(sizes) > 1:
        with open('./output/BenchmarkResults.txt', 'a') as f:
            f.write("\nStorage Format Comparison:\n")
            for fmt, size in sizes.items():
                f.write(f"  {fmt}: {size:.2f} MB\n")

            # calculate compression ratio
            if 'Parquet' in sizes and 'CSV' in sizes:
                ratio = sizes['CSV'] / sizes['Parquet']
                f.write(f"  Parquet is {ratio:.1f}x smaller than CSV\n")
            f.write("\n")

def run_coverage_tests():
    """
    Run tests with coverage reporting
    """
    print("\nRunning coverage tests...")

    with open('./output/BenchmarkResults.txt', 'a') as f:
        f.write("\n" + "="*70 + "\n")
        f.write("CODE COVERAGE RESULTS\n")
        f.write("="*70 + "\n")

    try:
        # Run gradle test with JaCoCo coverage
        result = subprocess.run(
            ['./gradlew', 'test', 'jacocoTestReport'],
            capture_output=True,
            text=True,
            timeout=300  # 5 minute timeout
        )

        if result.returncode == 0:
            print("  Coverage tests completed successfully")

            # Try to read JaCoCo HTML report summary
            coverage_file = './build/reports/jacoco/test/html/index.html'
            if os.path.exists(coverage_file):
                with open(coverage_file, 'r') as cf:
                    content = cf.read()

                    # Parse coverage percentages from HTML
                    import re

                    # Look for coverage percentages in the HTML report
                    instruction_match = re.search(r'Total.*?(\d+)%', content)

                    with open('./output/BenchmarkResults.txt', 'a') as f:
                        f.write("Coverage report generated at: build/reports/jacoco/test/html/index.html\n")
                        if instruction_match:
                            f.write(f"Overall coverage: {instruction_match.group(1)}%\n")
                        f.write(f"\nTest output:\n{result.stdout[-1000:]}\n")
                        f.write("="*70 + "\n\n")
            else:
                with open('./output/BenchmarkResults.txt', 'a') as f:
                    f.write("Coverage report not found at expected location\n")
                    f.write(f"Test output:\n{result.stdout[-1000:]}\n")
                    f.write("="*70 + "\n\n")
        else:
            print("  WARNING: Coverage tests failed!")
            with open('./output/BenchmarkResults.txt', 'a') as f:
                f.write("Coverage tests FAILED\n")
                f.write(f"Error output:\n{result.stderr[-1000:]}\n")
                f.write("="*70 + "\n\n")

    except subprocess.TimeoutExpired:
        print("  Coverage tests timed out")
        with open('./output/BenchmarkResults.txt', 'a') as f:
            f.write("Coverage tests TIMED OUT\n")
            f.write("="*70 + "\n\n")
    except Exception as e:
        print(f"  Error running coverage: {e}")
        with open('./output/BenchmarkResults.txt', 'a') as f:
            f.write(f"Error running coverage: {e}\n")
            f.write("="*70 + "\n\n")

def get_system_info():
    """
    Get basic system info for the benchmark report
    """
    with open('./output/BenchmarkResults.txt', 'a') as f:
        f.write("\n" + "="*70 + "\n")
        f.write("BENCHMARK SYSTEM INFO\n")
        f.write(f"Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write("="*70 + "\n")

        # OS info
        import platform
        f.write(f"OS: {platform.system()} {platform.release()}\n")
        f.write(f"Python: {platform.python_version()}\n")

        # check cluster info - try to get number of nodes
        try:
            result = subprocess.run(
                ['hdfs', 'dfsadmin', '-report'],
                capture_output=True,
                text=True,
                timeout=10
            )
            if result.returncode == 0:
                # count live datanodes
                live_nodes = result.stdout.count('Live datanodes')
                if live_nodes > 0:
                    f.write(f"Cluster nodes: 1 master + datanodes\n")
                else:
                    node_count = result.stdout.count('Name:')
                    if node_count > 0:
                        f.write(f"Cluster datanodes: {node_count}\n")
        except:
            pass

        f.write(f"Execution mode: local[*] or cluster\n")

        # try to get spark version
        try:
            result = subprocess.run(
                ['spark-submit', '--version'],
                capture_output=True,
                text=True,
                timeout=5
            )
            for line in result.stderr.split('\n'):
                if 'version' in line.lower():
                    f.write(f"Spark: {line.strip()}\n")
                    break
        except:
            f.write("Spark: version unknown\n")

        f.write("\n")

if __name__ == "__main__":
    # clear the benchmark file and create output directory
    os.makedirs('./output', exist_ok=True)

    # Remove old benchmark results to start fresh
    benchmark_file = './output/BenchmarkResults.txt'
    if os.path.exists(benchmark_file):
        os.remove(benchmark_file)
        print(f"Cleared previous benchmark results\n")

    print("Starting benchmark suite for ChargeWise Spark jobs")
    print("This might take a while...\n")

    # write system info
    get_system_info()

    # benchmark each job
    jobs_to_test = [
        'dcfc_mapjson',
        'dcfc_rec_map'
    ]

    results = []

    for job in jobs_to_test:
        try:
            result = run_benchmark(job, num_runs=3)
            results.append(result)
        except Exception as e:
            print(f"Error benchmarking {job}: {e}")

    # check file sizes
    check_file_sizes()
    compare_formats()

    # print summary
    print("\n" + "="*60)
    print("BENCHMARK COMPLETE")
    print("="*60)

    with open('./output/BenchmarkResults.txt', 'a') as f:
        f.write("\n" + "="*70 + "\n")
        f.write("OVERALL SUMMARY\n")
        f.write("="*70 + "\n")

        for r in results:
            line = f"{r['job']:20s} - Avg: {r['avg']:6.2f}s  (min: {r['min']:.2f}s, max: {r['max']:.2f}s)"
            print(line)
            f.write(line + "\n")

        total_time = sum(r['avg'] for r in results)
        f.write(f"\nTotal average time: {total_time:.2f} seconds\n")
        f.write("="*70 + "\n")

    print(f"\nAll results saved to: ./output/BenchmarkResults.txt")
