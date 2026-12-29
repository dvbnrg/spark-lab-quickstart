# spark-lab-quickstart

A Docker-based Apache Spark quickstart lab demonstrating core Spark features—RDDs, DataFrames, Spark SQL, and Structured Streaming—on a local standalone cluster.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) with Docker Compose (`docker compose`)
- `make` *(optional, for using the provided [`makefile`](makefile) shortcuts)*

## Cluster Architecture

[`docker-compose.yml`](docker-compose.yml) runs a 3-node standalone cluster using `apache/spark:3.5.10-scala2.12-java11-python3-r-ubuntu`:

| Service | Container | Resources | Ports |
| --- | --- | --- | --- |
| `spark-master` | `spark-master` | Master node | `7077` (RPC), `8080` (Web UI) |
| `spark-worker-1` | `spark-worker-1` | 1 core, 1 GB RAM | — |
| `spark-worker-2` | `spark-worker-2` | 1 core, 1 GB RAM | — |

The master Web UI is available at `http://localhost:8080` while the cluster is running.

## Quick Start

### Using `make`

```bash
# Start the Spark cluster and submit demo.py
make submit
```

### Without `make`

```bash
# Start the cluster in the background
docker compose up -d

# Submit the demo job
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-app/demo.py
```

When you are finished, tear down the cluster:

```bash
make down        # or: docker compose down
```

## What `demo.py` Demonstrates

[`demo.py`](demo.py) creates a `SparkSession` named `CoreFeaturesLab` connected to `spark://spark-master:7077` (with log level set to `WARN` to keep output readable) and walks through four core Apache Spark APIs in order before calling `spark.stop()` to release cluster resources.

### 1. RDDs (Resilient Distributed Datasets)

Demonstrates Spark's low-level distributed collection API and lazy execution model (transformations vs. actions):

- **Input**: Parallelizes three short sentences (`"spark is fast"`, `"spark is distributed"`, `"docker makes it easy"`) across the cluster with `sparkContext.parallelize()`.
- **Transformations**: Splits each line into words (`flatMap`), pairs each word with `1` (`map`), and sums counts per word (`reduceByKey`).
- **Action**: Calls `collect()` to trigger execution and return the `(word, count)` pairs to the driver (`'spark': 2`, `'is': 2`, and `1` for each remaining word).

### 2. DataFrame API

Demonstrates Spark's high-level, schema-aware API for structured data processing:

- **Input**: Builds a DataFrame with columns `["name", "dept", "salary_k"]` from four sample employee records across `Eng` (`140`, `160`) and `Ops` (`130`, `120`).
- **Aggregation**: Groups by `dept` and computes `avg("salary_k")` (aliased as `avg_salary`) and `count("*")` (aliased as `headcount`).
- **Output**: Calls `.show()` to print the summary table (`Eng`: avg `150.0`, headcount `2`; `Ops`: avg `125.0`, headcount `2`).

### 3. Spark SQL

Demonstrates interoperability between DataFrames and standard SQL on the same Spark execution engine:

- **View registration**: Exposes the employee DataFrame as a temporary view named `employees` using `createOrReplaceTempView("employees")`.
- **Query**: Executes:
  ```sql
  SELECT name, salary_k
  FROM employees
  WHERE salary_k > 135
  ORDER BY salary_k DESC
  ```
- **Output**: Displays `Bob` (`160`) followed by `Alice` (`140`).

### 4. Structured Streaming

Demonstrates continuous, stateful micro-batch processing using the same DataFrame abstraction:

- **Source**: Reads from Spark's built-in `rate` source (`rowsPerSecond=2`, `numPartitions=2`), which generates incrementing `(timestamp, value)` rows without needing an external broker like Kafka.
- **Transformation**: Buckets incoming rows into even (`0`) and odd (`1`) groups using `col("value") % 2` and maintains a running `count()`.
- **Sink & checkpointing**: Writes results to the `console` sink in `complete` output mode (printing the full updated count table on each trigger) with `truncate=false` and state checkpointed to `/tmp/spark/checkpoints/bucket_counts`.
- **Lifecycle**: Runs for 6 seconds (`time.sleep(6)`) so multiple micro-batches appear, then gracefully stops the stream via `query.stop()` and `query.awaitTermination()`.

## Available Commands

Run `make help` (or `make`) to list all [`makefile`](makefile) targets:

| Target | Description |
| --- | --- |
| `help` | Show available targets |
| `up` | Start Spark master and workers |
| `down` | Stop and remove containers and network |
| `restart` | Restart the Spark cluster |
| `ps` | Show container status |
| `logs` | Follow cluster logs |
| `submit` | Start the cluster (if needed) and submit `demo.py` |
| `shell` | Open an interactive bash shell in `spark-master` |
| `clean` | Remove containers, volumes, and orphans |

## Project Structure

```text
.
├── app/                 # Mounted into /opt/spark/work-app on all cluster nodes
│   └── demo.py          # Empty placeholder (shadowed by root demo.py on spark-master)
├── demo.py              # Main PySpark lab script (mounted read-only on spark-master)
├── docker-compose.yml   # Standalone Spark master + 2 workers definition
├── makefile             # Convenience targets for managing the cluster and running jobs
├── .replit              # Replit environment configuration
├── LICENSE              # BSD 3-Clause License
└── README.md
```

## License

This project is licensed under the BSD 3-Clause License. See [LICENSE](LICENSE) for details.
