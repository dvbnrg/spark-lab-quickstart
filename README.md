# spark-lab-quickstart

A Docker-based Apache Spark quickstart lab demonstrating core Spark features—RDDs, DataFrames, Spark SQL, and Structured Streaming—on a local standalone cluster.

## Prerequisites

You only need Docker with Docker Compose v2 on your host machine—Java, Python, and Apache Spark are **not** required locally because everything runs inside the `apache/spark:3.5.10-scala2.12-java11-python3-r-ubuntu` container image.

| Software | Required | Purpose |
| --- | --- | --- |
| [Docker](https://docs.docker.com/get-docker/) | Yes | Runs the Spark master and worker containers |
| Docker Compose (`docker compose`) | Yes | Orchestrates the 3-node cluster from [`docker-compose.yml`](docker-compose.yml) (included with Docker Desktop) |
| GNU `make` | Optional | Enables the shortcut commands in [`makefile`](makefile) |

### Installing Prerequisites

**macOS (Homebrew)**

```bash
# Installs Docker Desktop (includes Docker Engine and Docker Compose v2)
brew install --cask docker

# Optional: GNU make (macOS ships an older version via Xcode Command Line Tools)
brew install make
```

Open Docker Desktop once to start the Docker daemon before running the lab.

**Ubuntu / Debian**

```bash
# Install Docker Engine and the Compose v2 plugin via Docker's official repo
sudo apt-get update
sudo apt-get install -y ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu \
  $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
  sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin

# Optional: install make
sudo apt-get install -y make
```

*(Optionally add your user to the `docker` group with `sudo usermod -aG docker "$USER"` and log back in so you can run `docker` without `sudo`.)*

**Windows (WSL 2)**

1. Install [Docker Desktop for Windows](https://docs.docker.com/desktop/setup/install/windows-install/) and enable the WSL 2 backend.
2. *(Optional)* Inside your WSL Ubuntu terminal, install `make`:
   ```bash
   sudo apt-get update && sudo apt-get install -y make
   ```

### Verify Installation

```bash
docker --version
docker compose version
make --version   # optional
```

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

**Expected output** *(tuple order may vary)*:

```text
--- 1. RDD Word Count ---
[('spark', 2), ('is', 2), ('fast', 1), ('distributed', 1), ('docker', 1), ('makes', 1), ('it', 1), ('easy', 1)]
```

### 2. DataFrame API

Demonstrates Spark's high-level, schema-aware API for structured data processing:

- **Input**: Builds a DataFrame with columns `["name", "dept", "salary_k"]` from four sample employee records across `Eng` (`140`, `160`) and `Ops` (`130`, `120`).
- **Aggregation**: Groups by `dept` and computes `avg("salary_k")` (aliased as `avg_salary`) and `count("*")` (aliased as `headcount`).
- **Output**: Calls `.show()` to print the summary table (`Eng`: avg `150.0`, headcount `2`; `Ops`: avg `125.0`, headcount `2`).

**Expected output** *(row order may vary)*:

```text
--- 2. DataFrame API ---
+----+----------+---------+
|dept|avg_salary|headcount|
+----+----------+---------+
| Eng|     150.0|        2|
| Ops|     125.0|        2|
+----+----------+---------+
```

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

**Expected output**:

```text
--- 3. Spark SQL ---
+-----+--------+
| name|salary_k|
+-----+--------+
|  Bob|     160|
|Alice|     140|
+-----+--------+
```

### 4. Structured Streaming

Demonstrates continuous, stateful micro-batch processing using the same DataFrame abstraction:

- **Source**: Reads from Spark's built-in `rate` source (`rowsPerSecond=2`, `numPartitions=2`), which generates incrementing `(timestamp, value)` rows without needing an external broker like Kafka.
- **Transformation**: Buckets incoming rows into even (`0`) and odd (`1`) groups using `col("value") % 2` and maintains a running `count()`.
- **Sink & checkpointing**: Writes results to the `console` sink in `complete` output mode (printing the full updated count table on each trigger) with `truncate=false` and state checkpointed to `/tmp/spark/checkpoints/bucket_counts`.
- **Lifecycle**: Runs for 6 seconds (`time.sleep(6)`) so multiple micro-batches appear, then gracefully stops the stream via `query.stop()` and `query.awaitTermination()`.

**Expected output** *(exact batch count, counts, and row order will vary with timing)*:

```text
--- 4. Structured Streaming ---
-------------------------------------------
Batch: 0
-------------------------------------------
+------+-----+
|bucket|count|
+------+-----+
+------+-----+

-------------------------------------------
Batch: 1
-------------------------------------------
+------+-----+
|bucket|count|
+------+-----+
|0     |1    |
|1     |1    |
+------+-----+

-------------------------------------------
Batch: 2
-------------------------------------------
+------+-----+
|bucket|count|
+------+-----+
|0     |2    |
|1     |2    |
+------+-----+
```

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
| `e2e` | Full end-to-end run (`up`, `submit`, `down`) |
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
