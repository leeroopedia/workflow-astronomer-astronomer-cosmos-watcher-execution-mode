# Cosmos Watcher Execution Mode

> Run a dbt project as a single optimized build while maintaining per-model visibility and retry capability in Apache Airflow.

## Overview

### What is this?

The Watcher execution mode is a producer-consumer pattern for running dbt projects through [Astronomer Cosmos](https://github.com/astronomer/astronomer-cosmos). Instead of launching a separate dbt process for every model (which is the default behavior), it runs **one** `dbt build` command and creates individual Airflow sensor tasks that watch for each model's completion in real time.

### Why use this?

Running dbt model-by-model introduces significant overhead: each invocation pays the cost of dbt startup, profile resolution, partial parsing, and dependency resolution. For projects with hundreds of models, this overhead can exceed the actual computation time. Watcher mode eliminates this by running dbt once while preserving Airflow's per-model task visibility, logging, and retry capability — achieving up to **5x speedup** over per-model execution.

### When to use this?

Use Watcher mode when:

- Your dbt project has many models and per-model execution overhead is significant
- dbt startup time (profile loading, partial parsing) dominates actual model computation
- You want per-model visibility in the Airflow UI without per-model process overhead
- You need model-level retries without re-running the entire dbt build

**Example use cases:**

- Large analytics projects with 100+ dbt models running on a daily schedule
- Data platforms where dbt startup adds 10-30 seconds per model
- Teams that need individual model failure alerts while keeping total runtime low

---

## Quick Start

### Prerequisites

- Python 3.10+
- Apache Airflow 2.8+ (with triggerer configured for deferrable mode)
- [astronomer-cosmos](https://github.com/astronomer/astronomer-cosmos) >= 1.11.0
- dbt-core >= 1.5.0 with a database adapter (e.g., dbt-postgres)
- An Airflow connection configured for your target database

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-astronomer-astronomer-cosmos-watcher-execution-mode.git
cd workflow-astronomer-astronomer-cosmos-watcher-execution-mode
pip install -r requirements.txt
```

### Basic Usage

```bash
# Preview the configuration without building the DAG
python scripts/run_watcher_dag.py --config config/default.yaml --dry-run

# Validate your environment
python scripts/validate_setup.py --config config/default.yaml
```

To deploy, copy a DAG file into your Airflow `dags/` directory:

```bash
cp dags/watcher_dag.py $AIRFLOW_HOME/dags/
```

---

## Project Structure

```
workflow-astronomer-astronomer-cosmos-watcher-execution-mode/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── default.yaml               # Default configuration (all parameters)
├── src/
│   ├── __init__.py
│   ├── config/
│   │   ├── __init__.py
│   │   └── loader.py              # YAML config → Cosmos objects
│   ├── operators/
│   │   ├── __init__.py
│   │   └── producer.py            # Producer operator documentation
│   ├── sensors/
│   │   ├── __init__.py
│   │   └── consumer.py            # Consumer sensor documentation
│   ├── triggers/
│   │   ├── __init__.py
│   │   └── watcher_trigger.py     # Async trigger documentation
│   └── utils/
│       ├── __init__.py
│       ├── xcom.py                # XCom encode/decode helpers
│       └── validation.py          # Environment validation checks
├── dags/
│   ├── watcher_dag.py             # Simple DbtDag example
│   ├── watcher_taskgroup_dag.py   # DbtTaskGroup in a larger pipeline
│   └── watcher_synchronous_dag.py # Synchronous (non-deferrable) example
├── scripts/
│   ├── run_watcher_dag.py         # Build DAG from config (entry point)
│   ├── validate_setup.py          # Pre-flight environment checks
│   └── inspect_xcom.py            # Debug compressed XCom payloads
└── tests/
    ├── __init__.py
    ├── test_config_loader.py       # Config loading tests
    └── test_xcom_utils.py          # XCom encode/decode tests
```

**Why this structure?**

This follows data pipeline orchestration conventions: `dags/` contains deployable Airflow DAG definitions, `src/` holds reusable library code organized by Airflow component type (operators, sensors, triggers), `config/` externalizes all tunable parameters, and `scripts/` provides CLI entry points. The separation between `dags/` and `src/` keeps DAG files thin while allowing shared logic to be tested independently.

---

## Configuration

Edit `config/default.yaml` to customize the workflow. The configuration maps directly to Cosmos objects:

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `execution.execution_mode` | Must be `"watcher"` for this workflow | `"watcher"` |
| `execution.invocation_mode` | `"dbt_runner"` (real-time events) or `"subprocess"` (batch) | `"dbt_runner"` |
| `project.dbt_project_path` | Path to the dbt project on the Airflow worker | `/usr/local/airflow/dags/dbt/my_project` |
| `profile.conn_id` | Airflow connection ID for database access | `"airflow_db"` |
| `operator.deferrable` | Use async deferral for consumer sensors | `true` |
| `operator.poke_interval` | Seconds between XCom polls | `10` |
| `operator.execution_timeout_seconds` | Max time for the entire dbt build | `3600` |
| `render.select` | dbt select expressions (e.g., `["path:models/staging"]`) | `[]` (all) |
| `render.exclude` | dbt exclude expressions | `[]` (none) |

### Invocation Modes

| Mode | How it works | When to use |
|------|-------------|-------------|
| `dbt_runner` | Runs dbt in-process via `dbtRunner`. Streams per-model events to XCom in real time. | Default. Fastest startup. Requires dbt in the same Python environment. |
| `subprocess` | Runs dbt as a subprocess. Reads `run_results.json` after exit. | When dbt has dependency conflicts with the Airflow environment. |

### Deferrable vs Synchronous

| Mode | `deferrable` | Behavior |
|------|-------------|----------|
| Async (default) | `true` | Consumer sensors defer to the Airflow triggerer. Frees worker slots while waiting. |
| Synchronous | `false` | Consumer sensors hold a worker slot and poll XCom directly. Simpler to debug. |

---

## Detailed Usage

### Step-by-Step Guide

#### 1. Configure project and profile

Set `project.dbt_project_path` in `config/default.yaml` to point to your dbt project on the Airflow worker. Configure `profile.conn_id` with your Airflow database connection ID, or set `profile.profiles_yml_filepath` to use a static `profiles.yml`.

#### 2. Set execution mode to WATCHER

The default config already sets `execution.execution_mode: "watcher"`. Choose between `dbt_runner` (real-time, recommended) and `subprocess` (batch) for the invocation mode.

#### 3. Configure model selection

Use `render.select` and `render.exclude` to control which dbt models are included. These use standard dbt selector syntax:

```yaml
render:
  select: ["path:models/staging", "tag:daily"]
  exclude: ["tag:deprecated"]
```

#### 4. Set operator arguments

Configure timeouts and deferral behavior in the `operator` section. For large projects, increase `execution_timeout_seconds`. Set `deferrable: true` (default) for production use.

#### 5. Deploy the DAG

Copy one of the example DAGs to your Airflow `dags/` directory and update the configuration values:

```bash
cp dags/watcher_dag.py $AIRFLOW_HOME/dags/
```

#### 6. Monitor execution

In the Airflow UI, you'll see:
- **`run_dbt_build`** — the producer task running a single `dbt build`
- **One task per model** — consumer sensors showing individual model status

Failed models show as failed tasks. Retrying a consumer re-runs only that model in LOCAL mode.

### Advanced Options

#### Using DbtTaskGroup in a larger pipeline

See `dags/watcher_taskgroup_dag.py` for embedding watcher-mode dbt execution as a TaskGroup within a DAG that includes non-dbt tasks.

#### Debugging XCom payloads

The producer compresses XCom values (zlib + base64). Use the inspect script to decode them:

```bash
python scripts/inspect_xcom.py --decode "eJyrVkpMT..."
```

#### Cluster policy for triggerer routing

Cosmos provides a cluster policy plugin that routes consumer sensors to the triggerer queue. See the [Cosmos documentation](https://astronomer.github.io/astronomer-cosmos/getting_started/watcher-execution-mode.html) for configuration details.

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Code Style

The project uses standard Python conventions with type hints on all function signatures.

---

## Architecture

```
                    ┌─────────────────────┐
                    │  DbtDag / TaskGroup  │
                    │  (DAG parse time)    │
                    └─────────┬───────────┘
                              │
              ┌───────────────┼───────────────┐
              │               │               │
    ┌─────────▼──────┐ ┌─────▼─────┐ ┌───────▼──────┐
    │   Producer     │ │ Consumer  │ │  Consumer    │
    │ run_dbt_build  │ │ model_a   │ │  model_b     │  ...
    │ (dbt build)    │ │ (sensor)  │ │  (sensor)    │
    └───────┬────────┘ └─────▲─────┘ └──────▲───────┘
            │                │               │
            │    XCom push   │   XCom poll   │
            └────────────────┴───────────────┘
```

- **Producer**: Runs `dbt build` once. Pushes per-model status to XCom.
- **Consumers**: One sensor per model. Polls XCom (or defers to triggerer).
- **Retry**: Consumer retries re-run only the failed model in LOCAL mode.

---

## References

- [Astronomer Cosmos](https://github.com/astronomer/astronomer-cosmos) — the Airflow provider for dbt
- [Watcher Execution Mode Docs](https://astronomer.github.io/astronomer-cosmos/getting_started/watcher-execution-mode.html) — official Cosmos documentation
- [Cosmos Configuration Reference](https://astronomer.github.io/astronomer-cosmos/) — full API reference
- [Apache Airflow Deferrable Operators](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html) — triggerer and deferral concepts

---

## License

This project is provided under the MIT License.
