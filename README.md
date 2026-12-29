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

[`demo.py`](demo.py) connects to `spark://spark-master:7077` and runs four short examples:

1. **RDDs** — Parallelizes sample sentences and performs a word count with `flatMap`, `map`, and `reduceByKey`.
2. **DataFrame API** — Creates an employee DataFrame and aggregates average salary and headcount by department.
3. **Spark SQL** — Registers the DataFrame as a temporary view (`employees`) and runs a filtered, ordered SQL query.
4. **Structured Streaming** — Reads from the built-in `rate` source (2 rows/sec, 2 partitions), buckets values with `value % 2`, and writes running counts to the console in `complete` mode for 6 seconds using `/tmp/spark/checkpoints/bucket_counts` for checkpointing.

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
