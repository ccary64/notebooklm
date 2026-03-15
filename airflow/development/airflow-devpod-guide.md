# Apache Airflow 2.10.4 in DevPod

> **Platform Engineering — Developer Guide**

---

## Overview

This guide explains how to get **Apache Airflow 2.10.4** running inside a **DevPod** workspace using the platform-provided container image. The image ships with a curated set of Airflow plugins already installed, Python dependencies managed by `uv`, and core plugin configuration baked in via environment variables. Your job as a developer is to layer your project-specific configuration on top using `.env` files and a SQLite-backed local database for fast iteration — no external Postgres or Redis required.

> ⚠️ **Note:** All commands in this guide are executed inside the DevPod workspace container, whether you are connected via SSH, VS Code, or the browser-based IDE.

---

## Prerequisites

Before you begin, ensure you have the following in place:

- A DevPod workspace provisioned from the platform image (Airflow + plugins pre-installed via `uv`)
- A clone of your DAG repository inside the workspace (e.g. under `~/workspace/my-dags`)
- Python 3.11+ available — verify with `python --version`
- The `uv` package manager available — verify with `uv --version`

---

## Understanding the Platform Image

The platform image pre-installs Airflow and its dependencies so you don't have to manage the core installation yourself. Here is what is already done for you:

- Airflow 2.10.4 and all provider packages are installed into a `uv`-managed virtual environment
- Platform-specific plugins (hooks, operators, sensors) are installed and importable from your DAGs
- Airflow plugin registration environment variables are set in the image — you do not need to configure these yourself
- The `AIRFLOW_HOME` variable points to a writable directory within the workspace

What is **not** configured for you — and is your responsibility as the DAG developer — is everything project-specific:

- Connection strings and credentials for your external systems
- Variable values your DAGs read at runtime
- Pool sizes, parallelism tuning, and scheduler settings
- The location of your DAGs folder

> ✅ **Security reminder:** Never commit `.env` files to source control. Add them to `.gitignore`. The platform team will provide a `.env.example` template for your project.

---

## Recommended Project Layout

A clean project layout keeps your DAGs, tests, config, and environment files clearly separated:

```
my-dags/
├── dags/                   # Your DAG Python files
│   ├── __init__.py
│   └── my_pipeline.py
├── my_pipeline_lib/        # Business logic as an importable package
│   ├── __init__.py
│   └── transforms.py
├── tests/                  # Unit and integration tests
│   ├── __init__.py
│   └── test_my_pipeline.py
├── .env                    # Local dev secrets — NEVER commit
├── .env.example            # Committed template with dummy values
├── pyproject.toml          # Declares the project as an installable package
└── README.md
```

Note there is no `plugins/` folder in this layout. That is intentional — see the [Keeping Code Out of the plugins/ Folder](#keeping-code-out-of-the-plugins-folder) section below for why.

### Making my_pipeline_lib Importable

`my_pipeline_lib` needs to be on `sys.path` for both Airflow (when the scheduler parses your DAGs and when tasks execute) and pytest (when your tests import from it). There are three ways to achieve this — pick whichever fits your workflow.

**Option 1 — Set `PYTHONPATH` in your `.env`:**

The simplest option. No installation step needed — just add your project root to `PYTHONPATH` and Python will find `my_pipeline_lib` directly:

```bash
PYTHONPATH=/home/user/workspace/my-dags
```

Because this is in your `.env` and sourced at shell startup, it applies automatically to both Airflow and any pytest runs in the same terminal.

**Option 2 — Install with pip:**

Verify that `pip` resolves to the Airflow environment first, then install the project in editable mode:

```bash
which pip
# Should be /home/airflow/.local/bin/pip

pip install -e .
```

Your `pyproject.toml` needs at minimum:

```toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[project]
name = "my-pipeline"
version = "0.1.0"
```

**Option 3 — Use `uv` pointed at the Airflow Python:**

If you prefer `uv`, pin it to the Airflow Python so the venv it creates is based on the correct interpreter. Set `UV_PYTHON` in your `.env`:

```bash
UV_PYTHON=/home/airflow/.local/bin/python
```

or pin it in `pyproject.toml`:

```toml
[tool.uv]
python = "/home/airflow/.local/bin/python"
```

Then install as normal:

```bash
uv pip install -e .
```

---

Whichever option you choose, both your DAGs and your tests can import from `my_pipeline_lib` with no path manipulation:

```python
from my_pipeline_lib.transforms import transform_records
```

---

## Configuration via Environment Variables

All Airflow configuration is driven by environment variables prefixed with `AIRFLOW__`. The pattern is `AIRFLOW__<SECTION>__<KEY>`, which maps directly to entries in `airflow.cfg`. For local development you manage these in a `.env` file at the root of your project.

### Creating Your .env File

Copy the platform-provided `.env.example` to `.env` and fill in your values:

```bash
cp .env.example .env
```

A fully configured `.env` file for local SQLite development looks like this:

```bash
# ── Core ──────────────────────────────────────────────────
AIRFLOW__CORE__DAGS_FOLDER=/home/user/workspace/my-dags/dags
AIRFLOW__CORE__EXECUTOR=SequentialExecutor
AIRFLOW__CORE__LOAD_EXAMPLES=False

# ── Database — SQLite for local dev ───────────────────────
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////home/user/workspace/my-dags/airflow.db

# ── Scheduler ─────────────────────────────────────────────
AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL=10
AIRFLOW__SCHEDULER__MIN_FILE_PROCESS_INTERVAL=5

# ── Webserver ─────────────────────────────────────────────
AIRFLOW__WEBSERVER__EXPOSE_CONFIG=True
AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8080

# ── Logging ───────────────────────────────────────────────
AIRFLOW__LOGGING__BASE_LOG_FOLDER=/home/user/workspace/my-dags/logs
AIRFLOW__LOGGING__LOG_LEVEL=INFO

# ── Your project connections ──────────────────────────────
AIRFLOW_CONN_MY_DATABASE=postgresql://user:pass@host:5432/mydb
AIRFLOW_CONN_MY_API=https://api.example.com?extra__token=mytoken

# ── Your project variables ────────────────────────────────
AIRFLOW_VAR_TARGET_ENV=dev
AIRFLOW_VAR_BATCH_SIZE=500
```

### Loading .env with python-dotenv

Airflow does not automatically read `.env` files. You need to load it before the Airflow CLI is called, or load it from within your application entrypoint. The recommended approach for DevPod is to add dotenv loading to your shell profile so it applies automatically.

Install `python-dotenv` into the Airflow Python environment:

```bash
/home/airflow/.local/bin/pip install python-dotenv
```

Then add the following to your `~/.bashrc` or `~/.zshrc` inside the workspace, so the vars are exported every time you open a terminal:

```bash
# Auto-load .env when entering the project directory
export DOTENV_PATH="/home/user/workspace/my-dags/.env"
if [ -f "$DOTENV_PATH" ]; then
    set -a
    source "$DOTENV_PATH"
    set +a
fi
```

Alternatively, you can prefix any Airflow CLI command with `dotenv run`:

```bash
# Run any airflow command with .env loaded
dotenv run -- airflow dags list
dotenv run -- airflow scheduler
```

> 💡 The `set -a` / `set +a` pattern exports every variable defined in the `.env` to the environment automatically. This is the most frictionless approach for developer workspaces.

---

## Keeping Code Out of the plugins/ Folder

The platform provides its hooks, operators, and sensors as a Python package already installed in the container image. You do not need to do anything to make those imports available — they are installed into `/home/airflow/.local` and are on `sys.path` when Airflow runs. Just import them directly in your DAGs:

```python
from platform_lib.hooks.my_hook import MyHook
from platform_lib.operators.my_operator import MyOperator
```

For your own project code, the same principle applies. Keep it out of `plugins/` and install it as a proper package instead (see the project layout section above).

### Why Not the plugins/ Folder?

Airflow scans the `plugins/` directory on every scheduler cycle and on every DAG file parse. Anything placed there is re-imported frequently, which creates a few real problems:

- **Slow DAG parsing.** Every file in `plugins/` is executed during the scan, even if it is not needed for the DAG being parsed. As the folder grows, this directly adds latency to the scheduler's DAG refresh cycle.
- **Import side effects at scan time.** If any module in `plugins/` has top-level code that runs on import — connecting to a database, reading a config file, making an HTTP call — that code runs repeatedly and unpredictably during the scan cycle, not just when a task executes.
- **Harder to test.** Code in `plugins/` is not a proper Python package. You cannot import it cleanly in pytest without path manipulation, and IDEs often fail to resolve it for autocomplete and navigation.
- **No version pinning.** Files dropped into `plugins/` have no version or dependency metadata. A proper installable package declared in `pyproject.toml` gives you explicit dependency management.

> ⚠️ If you find yourself copying files into a `plugins/` folder to make an import work, that is a signal to fix the package structure instead. The short-term convenience creates long-term pain in scheduler performance and test maintainability.

---

## Using uv Without Losing Platform Modules

Airflow and all the pre-installed platform packages live at `/home/airflow/.local`. Any dependencies you add must go into that same environment, otherwise they will be invisible to Airflow at runtime.

Before installing anything, verify that the default `pip` and `python` in your workspace still resolve to the Airflow environment:

```bash
which pip
which python
# Both should be /home/airflow/.local/bin/
```

If they do, use `pip` normally and everything lands in the right place.

If you are using `uv`, you must pin it to the Airflow Python, otherwise uv will pick its own Python and the venv it creates will not have access to Airflow or the platform packages. Set `UV_PYTHON` in your `.env`:

```bash
UV_PYTHON=/home/airflow/.local/bin/python
```

or pin it in `pyproject.toml`:

```toml
[tool.uv]
python = "/home/airflow/.local/bin/python"
```

With the Python pinned, `uv sync` and `uv run` work as expected — the venv uv creates will be based on the correct Python and Airflow will be accessible. Without it, the venv will be based on a different Python and the platform packages will not be present.

---

## Starting Airflow in Developer Mode

In all cases, `airflow standalone` is the right command. It initialises the database, creates an admin user on first run, and starts the scheduler and webserver in a single process. Airflow will print the generated admin password to the console, and the UI will be available at `http://localhost:8080`.

```bash
airflow standalone
```

> 💡 `airflow standalone` is explicitly intended for development use and is not suitable for production.

The only choice you need to make is which database backend to use, which determines the executor. Set the appropriate options in your `.env` before starting.

### Option A — SQLite (Zero Setup)

SQLite requires nothing beyond the file system and is the fastest way to get started. The catch is that SQLite cannot handle concurrent writes, so you must use `SequentialExecutor` — tasks run one at a time. This is fine for writing and validating DAG logic, but you cannot test parallel task behaviour locally.

```bash
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////home/user/workspace/my-dags/airflow.db
AIRFLOW__CORE__EXECUTOR=SequentialExecutor
```

To reset, delete the file and re-run `airflow standalone`:

```bash
rm ~/workspace/my-dags/airflow.db && airflow standalone
```

### Option B — Postgres Sidecar (Parallel Tasks)

If you need `LocalExecutor` to run tasks in parallel, use the Postgres sidecar devfile (see the [Devfile Configuration](#devfile-configuration) section). The Postgres container starts alongside your workspace automatically — no manual container management needed.

The corresponding `.env` settings are:

```bash
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@localhost:5432/airflow
AIRFLOW__CORE__EXECUTOR=LocalExecutor
```

To reset the Postgres database:

```bash
podman exec airflow-postgres psql -U airflow -c "DROP DATABASE airflow; CREATE DATABASE airflow;"
airflow standalone
```

---

## Writing DAGs That Are Easy to Develop and Test Locally

This is one of the most important sections of this guide. A common source of pain in local Airflow development — and a recurring cause of production performance issues — comes down to a single mistake: **running code at DAG parse time that should only run inside a task**.

Airflow's scheduler continuously parses every file in your DAGs folder to build its internal representation of your pipelines. This happens frequently — every few seconds by default. Any code that runs at module level, or during DAG and task definition outside of a task function body, runs on every single one of those parse cycles.

### The Problem: Top-Level API Calls, Secret Fetches, and Connections

It is tempting to write DAGs like this:

```python
# ❌ BAD — these all run on every scheduler parse cycle
import requests

API_BASE_URL = requests.get("https://config-service/api/base-url").text
SECRET = get_secret_from_vault("my-dag-secret")    # SDK call at import time
DB_CONN = create_engine(os.environ["DATABASE_URL"]) # Connection at import time

@dag(schedule='@daily', start_date=datetime(2024, 1, 1), catchup=False)
def my_pipeline():

    @task
    def extract():
        response = requests.get(f"{API_BASE_URL}/data")
        ...
```

This pattern causes several real problems.

**Performance issues in production.** The scheduler parses DAGs constantly. Every HTTP call, secret fetch, or database connection at module level adds latency to the parse cycle. In a deployment with dozens of DAGs this compounds quickly — the scheduler falls behind, DAG updates are slow to appear in the UI, and the metadata database gets hit with connection attempts that have nothing to do with task execution. In the worst cases, a slow config service or secret backend can cause the entire scheduler parse loop to stall.

**Broken local development.** Your DevPod workspace doesn't have network access to production config services, secret backends, or internal databases. The moment you clone the repo and run `airflow standalone`, every DAG that makes top-level network calls will fail to parse. The Airflow UI will show import errors for all of them, and you cannot inspect the DAG structure, trigger test runs, or work on task logic without first configuring credentials for systems you may not even need for the work at hand.

**Silent failures.** If a top-level secret fetch or HTTP call raises an exception during parsing, Airflow catches it and records it as a DAG import error — the DAG silently disappears from the scheduler. There is no alerting on parse errors by default. A broken top-level call can quietly take a DAG offline without anyone noticing until a scheduled run is missed.

### The Fix: Move Everything Into Task Bodies

All I/O, secret fetches, API calls, and connection setup belong inside task function bodies — not at module level, not in `default_args`, and not in operator constructors unless the operator is explicitly designed to defer the call:

```python
# ✅ GOOD — I/O only happens when the task actually executes
from airflow.decorators import dag, task
from datetime import datetime

@dag(schedule='@daily', start_date=datetime(2024, 1, 1), catchup=False)
def my_pipeline():

    @task
    def extract():
        # Imports and I/O inside the task body — runs only at execution time
        import requests
        from my_lib.secrets import get_secret

        api_url = get_secret("api-base-url")
        token = get_secret("api-token")
        return requests.get(api_url, headers={"Authorization": token}).json()

    @task
    def transform(records):
        from my_pipeline_lib.transforms import apply_rules
        return apply_rules(records)

    transform(extract())
```

The DAG file itself now contains only structure — task definitions, dependencies, schedule, and metadata. It parses in milliseconds with no network calls, no credential requirements, and no external dependencies. You can open this DAG in a freshly cloned repo with a minimal `.env` file and it will parse correctly.

### Using Environment Variables as Local Stubs

For local development, use `.env` to provide stub values for anything your tasks will look up at runtime. This lets you run tasks locally against mock data or a test fixture without changing any DAG code:

```bash
# .env — local stubs that let tasks run without hitting real systems
AIRFLOW_CONN_MY_API=http://localhost:9999?extra__token=fake-token
AIRFLOW_VAR_API_BASE_URL=http://localhost:9999
```

The same DAG that reads `AIRFLOW_VAR_API_BASE_URL` in your DevPod workspace will read the real value from a proper secret backend in production — no code change required.

### What Is Safe at Module Level

Not all module-level code is problematic. The following are safe:

```python
# ✅ Safe at module level — no I/O, no network, no side effects
from datetime import datetime, timedelta
from airflow.decorators import dag, task

DEFAULT_ARGS = {
    "owner": "my-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
}

SCHEDULE = "@daily"
```

The rule of thumb: if the code could fail due to a missing network connection, missing credential, or unavailable external service — it belongs inside a task.

---

## Unit Testing DAGs

Good DAG tests give you confidence that your pipelines are structurally correct and that your task logic behaves as expected — before you ever run them in the scheduler. Airflow 2.x has strong support for lightweight unit testing without requiring a running Airflow instance.

### Installing Test Dependencies

Add your testing libraries via `uv add --dev`. The platform image ships with Airflow, but you manage your test tooling locally:

```bash
uv add --dev pytest pytest-mock
```

### Test Configuration — pytest.ini

Create a `pytest.ini` (or `[tool.pytest.ini_options]` section in `pyproject.toml`) to set consistent Airflow env vars for all test runs:

```ini
# pytest.ini
[pytest]
testpaths = tests
env =
    AIRFLOW__CORE__EXECUTOR=LocalExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow_test.db
    AIRFLOW__CORE__LOAD_EXAMPLES=False
    AIRFLOW__CORE__UNIT_TEST_MODE=True
```

Note the use of `AIRFLOW__CORE__UNIT_TEST_MODE=True`. This disables several background threads and speeds up test collection significantly.

### Writing DAG Integrity Tests

Start with a simple integrity test that verifies every DAG in your folder can be imported without errors and has no cycles:

```python
# tests/test_dag_integrity.py
import pytest
from pathlib import Path
from airflow.models import DagBag

DAGS_FOLDER = str(Path(__file__).parent.parent / "dags")

@pytest.fixture(scope="session")
def dag_bag():
    return DagBag(dag_folder=DAGS_FOLDER, include_examples=False)

def test_no_import_errors(dag_bag):
    assert not dag_bag.import_errors, \
        f"DAG import errors: {dag_bag.import_errors}"

def test_dags_are_not_empty(dag_bag):
    assert len(dag_bag.dags) > 0, "No DAGs found in dags folder"

def test_all_dags_have_tags(dag_bag):
    for dag_id, dag in dag_bag.dags.items():
        assert dag.tags, f"DAG '{dag_id}' has no tags"

def test_all_dags_have_owner(dag_bag):
    for dag_id, dag in dag_bag.dags.items():
        assert dag.default_args.get("owner"), \
            f"DAG '{dag_id}' is missing an owner in default_args"
```

If your DAGs follow the guidance in the previous section — no top-level I/O — these tests will run cleanly with no mocking required, no network access, and no credentials configured. If they fail with import errors, that is a strong signal that something is running at module level that should not be.

### Testing Task Logic

Keep your business logic in a proper package (installed in editable mode via `uv`) so it can be tested without any Airflow involvement:

```python
# my_pipeline_lib/transforms.py
def transform_records(records: list[dict]) -> list[dict]:
    return [{**r, "value": int(r["value"])} for r in records]
```

```python
# tests/test_transforms.py
from my_pipeline_lib.transforms import transform_records

def test_transform_empty_input():
    result = transform_records([])
    assert result == []

def test_transform_casts_value_to_int():
    result = transform_records([{"value": "10"}])
    assert result[0]["value"] == 10
```

Because the logic lives in a proper package, the import works cleanly in tests without any path manipulation. This is one of the concrete benefits of avoiding the `plugins/` folder.

### Testing with Mocked Connections

Use `pytest-mock` to test operators and hooks that depend on platform connections without hitting real external systems:

```python
# tests/test_my_operator.py
from unittest.mock import MagicMock

def test_operator_calls_api(mocker):
    mock_hook = mocker.patch(
        "my_pipeline.MyPlatformHook.get_conn",
        return_value=MagicMock()
    )

    from my_pipeline import MyOperator
    op = MyOperator(task_id="test", conn_id="my_api")
    op.execute(context={})

    mock_hook.assert_called_once()
```

### Running Tests

Run the full test suite from the project root:

```bash
# With .env loaded
pytest

# Only integrity tests
pytest tests/test_dag_integrity.py -v

# Quiet mode during active development
pytest --tb=short -q
```

> 💡 On first run, Airflow will create a temporary `airflow_test.db` in `/tmp`. This is discarded between test sessions — you do not need to manage it manually.

---

## Devfile Configuration

Below are two full devfile examples for Airflow projects. Both expose the webserver port and set the environment variables Airflow needs. The difference is the database backend.

### Option A — SQLite (SequentialExecutor)

The simplest setup. No extra containers, no additional services. Use this when you just need to develop and test DAG logic locally.

```yaml
schemaVersion: 2.2.0

metadata:
  name: my-airflow-project

components:
  - name: dev
    container:
      image: registry.example.com/platform/airflow-devenv:latest
      memoryLimit: 4Gi
      cpuLimit: "2"
      mountSources: true
      endpoints:
        - name: airflow-webserver
          targetPort: 8080
          exposure: public
          protocol: http
      env:
        - name: AIRFLOW__CORE__DAGS_FOLDER
          value: /projects/my-airflow-project/dags
        - name: AIRFLOW__CORE__EXECUTOR
          value: SequentialExecutor
        - name: AIRFLOW__CORE__LOAD_EXAMPLES
          value: "False"
        - name: AIRFLOW__DATABASE__SQL_ALCHEMY_CONN
          value: sqlite:////projects/my-airflow-project/airflow.db
        - name: AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL
          value: "10"
        - name: AIRFLOW__WEBSERVER__WEB_SERVER_PORT
          value: "8080"
        - name: AIRFLOW__LOGGING__BASE_LOG_FOLDER
          value: /projects/my-airflow-project/logs
        - name: PYTHONPATH
          value: /projects/my-airflow-project

commands:
  - id: start-airflow
    exec:
      label: "Start Airflow"
      component: dev
      commandLine: "airflow standalone"
      workingDir: /projects/my-airflow-project
  - id: run-tests
    exec:
      label: "Run Tests"
      component: dev
      commandLine: "pytest"
      workingDir: /projects/my-airflow-project
```

### Option B — Postgres Sidecar (LocalExecutor)

Adds a Postgres container as a sidecar component so you can use `LocalExecutor` and run tasks in parallel. The two containers share a network within the DevPod workspace, so Airflow can reach Postgres at `localhost:5432`.

```yaml
schemaVersion: 2.2.0

metadata:
  name: my-airflow-project

components:
  - name: dev
    container:
      image: registry.example.com/platform/airflow-devenv:latest
      memoryLimit: 4Gi
      cpuLimit: "2"
      mountSources: true
      endpoints:
        - name: airflow-webserver
          targetPort: 8080
          exposure: public
          protocol: http
      env:
        - name: AIRFLOW__CORE__DAGS_FOLDER
          value: /projects/my-airflow-project/dags
        - name: AIRFLOW__CORE__EXECUTOR
          value: LocalExecutor
        - name: AIRFLOW__CORE__LOAD_EXAMPLES
          value: "False"
        - name: AIRFLOW__DATABASE__SQL_ALCHEMY_CONN
          value: postgresql+psycopg2://airflow:airflow@localhost:5432/airflow
        - name: AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL
          value: "10"
        - name: AIRFLOW__WEBSERVER__WEB_SERVER_PORT
          value: "8080"
        - name: AIRFLOW__LOGGING__BASE_LOG_FOLDER
          value: /projects/my-airflow-project/logs
        - name: PYTHONPATH
          value: /projects/my-airflow-project

  - name: postgres
    container:
      image: postgres:15
      memoryLimit: 1Gi
      endpoints:
        - name: postgres
          targetPort: 5432
          exposure: internal
      env:
        - name: POSTGRES_USER
          value: airflow
        - name: POSTGRES_PASSWORD
          value: airflow
        - name: POSTGRES_DB
          value: airflow

commands:
  - id: start-airflow
    exec:
      label: "Start Airflow"
      component: dev
      commandLine: "airflow standalone"
      workingDir: /projects/my-airflow-project
  - id: run-tests
    exec:
      label: "Run Tests"
      component: dev
      commandLine: "pytest"
      workingDir: /projects/my-airflow-project
```

> 💡 With the Postgres sidecar, `airflow standalone` may start before Postgres is fully ready on the first workspace boot. If you see connection errors on first start, wait a few seconds and run `airflow standalone` again.

Note there is no `podman run` needed in either case — the Postgres container is managed by DevPod as part of the workspace definition. Both containers start and stop together with the workspace.
---

## Quick Reference

| Task | Command |
|---|---|
| Start everything (no deferrable ops) | `airflow standalone` |
| Initialise database (manual mode) | `airflow db migrate` |
| Create admin user (manual mode) | `airflow users create --username admin ...` |
| Start scheduler | `airflow scheduler` |
| Start webserver | `airflow webserver --port 8080` |
| Start triggerer (deferrable ops only) | `airflow triggerer` |
| List DAGs | `airflow dags list` |
| Trigger a DAG run | `airflow dags trigger my_dag_id` |
| Run unit tests | `pytest` |
| Reset local database | `rm airflow.db && airflow standalone` |
| Install project lib in editable mode | `/home/airflow/.local/bin/pip install -e .` |
| Load .env for one command | `dotenv run -- airflow dags list` |

---

> Questions or issues? Reach out in the platform engineering Slack channel or raise a GitHub issue on the devfile templates repository.
