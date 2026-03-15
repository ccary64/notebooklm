# Testing and Packaging Apache Airflow DAGs in GitLab CI with UV

## The Model: Platform Team vs. Everyone Else

This article assumes a specific ownership model. Being explicit about it upfront matters because it changes everything about how CI, Docker builds, and repository structure are designed.

The **platform team** owns and publishes a base Airflow Docker image. This image contains everything needed to run Airflow: Airflow itself at a pinned version, all provider packages, and the organisation's internal platform libraries — shared operators, hooks, sensors, and any other abstractions that DAG authors build on top of. This image is the complete Python environment. It is the contract.

All other teams — referred to here as DAG teams — own some combination of DAG files and supporting Python modules. They do not manage Airflow versions. They do not install providers. They do not add third-party packages. They `FROM` the platform image, copy their files in, and ship that.

This constraint is deliberate. When a DAG fails to import, there are only two possible causes: either the DAG file itself has a bug, or it's calling a platform API incorrectly. There's no third category of "the wrong packages were installed." That category simply doesn't exist in this model.

---

## Team Ownership Patterns

Real organisations are not uniform. The simple picture of "one team writes DAGs" breaks down quickly. Here are the common patterns that emerge, and how each one changes the repository and pipeline design:

**Pattern 1 — Self-contained team.** A single team owns both the modules and the DAGs that use them. Everything lives in one repository. This is the simplest case and the starting point for most teams.

**Pattern 2 — Shared modules, multiple DAG repos.** A team (often a data platform or data engineering foundations team) maintains a library of modules — transformation helpers, internal API clients, schema definitions — that multiple other teams' DAGs depend on. The modules live in their own repository. DAG teams consume them via git submodules. Each DAG team has its own repository and its own CI pipeline that independently verifies its DAGs against both the platform image and the correct version of the shared modules.

**Pattern 3 — Shared modules, combined DAG bundle.** Multiple teams contribute DAGs that all depend on the same shared modules, and those DAGs need to be deployed together into a single Airflow environment. A "bundle" repository aggregates DAGs from multiple teams via git submodules and produces a single Docker image. Each contributing team still has their own repository and CI for their DAGs in isolation; the bundle repo has its own CI that validates the combined set.

**Pattern 4 — Multiple independent DAG teams, one Airflow environment.** Several teams contribute DAGs to a shared Airflow deployment, but their DAGs don't share any modules. Each team has their own repository and CI pipeline, and each produces their own Docker image. The Airflow environment may use an init container or a custom entrypoint to merge DAG directories from multiple images, or the platform team manages a bundle that pulls them all together.

Git submodules are the mechanism that makes Patterns 2, 3, and 4 workable. The following sections explain each pattern and show how submodules fit in.

---

## Why the Platform Image Version You Test Against Matters Enormously

Before getting into repository patterns, this concept deserves its own section because it applies to every team regardless of which pattern they use.

Your DAGs don't run in an abstract Python environment. They run in a specific version of the platform image. When you write a DAG that calls `platform_libs.operators.MyOperator`, you are calling the version of `MyOperator` that exists in that specific image. If you test against a different version, you are not testing what will actually happen in production.

The failure mode is predictable: the platform team ships a new base image. A DAG team's CI pipeline pulls `latest`, or has no explicit image reference at all, and tests pass. The DAG is deployed. In production, the workers are still on the previous image version, or the workers were just updated to a newer version than CI tested against. The DAG imports an operator that was renamed or removed. The Scheduler logs an import error at midnight. CI was green.

**Pin your CI test environment to the exact image tag currently deployed in the target environment.** This is not optional. It is the only way to guarantee that "tests passed" means "this DAG will parse in production."

This pin belongs in `.gitlab-ci.yml` as an explicit variable:

```yaml
variables:
  PLATFORM_IMAGE: registry.your-org.com/platform/airflow-base:2.10.2-v2.1
```

When the platform team releases a new image, DAG teams update this variable as part of their upgrade process. The CI pipeline is then explicitly testing against what will run.

### Testing Against Two Images During an Upgrade

Upgrades don't happen instantaneously. There's a period — sometimes days, sometimes weeks — where some environments are on the old image and some are on the new one. A DAG team may need to ship changes that work on both.

GitLab CI makes this straightforward. Run DAG integrity tests twice in parallel, against both image versions. If tests pass on both, the DAG is safe to deploy anywhere. If tests fail on the new image, you know exactly what needs to change before the environment upgrade happens:

```yaml
.dag_integrity_template: &dag_integrity_base
  stage: test
  script:
    - uv sync --frozen --extra dev
    - airflow db init
    - uv run pytest
        tests/test_dag_integrity.py
        tests/test_dag_structure.py
        -v --tb=long
        --junitxml=dag-report-${PLATFORM_VERSION_LABEL}.xml
  artifacts:
    reports:
      junit: dag-report-${PLATFORM_VERSION_LABEL}.xml
    when: always

dag-integrity-current:
  <<: *dag_integrity_base
  image: registry.your-org.com/platform/airflow-base:2.10.2-v2.1
  variables:
    PLATFORM_VERSION_LABEL: "current"
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: "sqlite:////tmp/airflow_ci.db"
    AIRFLOW_HOME: "/tmp/airflow"

dag-integrity-next:
  <<: *dag_integrity_base
  image: registry.your-org.com/platform/airflow-base:2.11.0-v1.0
  variables:
    PLATFORM_VERSION_LABEL: "next"
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: "sqlite:////tmp/airflow_ci_next.db"
    AIRFLOW_HOME: "/tmp/airflow_next"
  allow_failure: true   # Failures are warnings until the upgrade is complete
```

The `allow_failure: true` on the next-version job is deliberate. During a transition, failures against the new image are information — they tell you what needs to change — but they should not block deployments to environments still on the current image. Once all environments have migrated, the `next` job becomes the `current` job and `allow_failure` is removed.

This pattern also works proactively. When the platform team is preparing a major release, they ask all DAG teams to add the `next` job ahead of the rollout. This gives organisation-wide visibility into compatibility issues weeks before migration, rather than discovering them one team at a time on upgrade day.

---

## Toolchain Overview

| Tool | Purpose |
|---|---|
| **UV** | Manages the test toolchain — pre-installed in the platform image, not used for runtime deps |
| **Ruff** | Linting and formatting — fast, but cannot resolve imports against installed packages |
| **Pyright** | Static import resolution — catches renamed/removed modules regardless of whether the package has type annotations |
| **Pytest** | Unit tests and DAG integrity tests — the runtime backstop |
| **Git submodules** | Composing repos: shared modules into DAG repos, DAG repos into bundles |
| **Docker** | Extending the platform base image with DAGs and modules |
| **GitLab CI** | Pipeline orchestration |

UV's role here is narrow. Because DAG teams don't manage runtime dependencies, `pyproject.toml` only contains the test toolchain. UV is pre-installed in the platform image, so CI jobs can call `uv sync` directly with no bootstrap step. The platform image handles everything else.

### Why Ruff Alone Is Not Enough, and Why Pyright Fills the Gap

This distinction is important enough to call out explicitly because it is the source of a very common false sense of security.

Ruff is a linter. It parses your Python source and checks it against rules about style, correctness, and anti-patterns. It is extremely fast because it never needs to leave the file it is analysing — it does not import anything, does not inspect installed packages, and does not resolve what any name refers to at runtime. This is not a limitation; it is simply not what a linter is for.

This means Ruff will pass the following line with no complaint:

```python
from platform_libs.operators import OperatorRenamedLastSprint
```

As far as Ruff is concerned, that is valid Python syntax. Whether `OperatorRenamedLastSprint` exists in the installed version of `platform_libs` is entirely outside Ruff's scope.

Pylint does perform import resolution by actually importing modules at check time, which would catch this. But pylint's approach of executing imports as a side effect of analysis makes it slow, hard to configure cleanly in a multi-package environment, and prone to interference from packages that do side-effectful things at import time. It is not a good fit for a fast, reliable CI pipeline.

Pyright takes a better approach. It performs static analysis of the installed package structure on disk — inspecting `__init__.py` files, module directories, and exported names — without executing any code. This means it catches `OperatorRenamedLastSprint` not existing in `platform_libs` even if `platform_libs` is a completely untyped package with no stubs or type annotations. Pyright does not need annotations to tell you that a name doesn't exist — it just looks at what names are actually present in the installed package.

When Pyright runs inside the platform image in CI, it is inspecting the actual installed packages that will be present when the DAG runs in production. A platform team rename that wasn't communicated becomes a Pyright error in the next CI run against the new image, before any DAG is deployed.

The combination covers the full static analysis surface:

- **Ruff** catches style violations, unused imports, anti-patterns, and formatting — things that don't require import resolution and are fast to check on any machine
- **Pyright** catches broken import paths, removed names, and attribute access on things that don't exist — things that require knowing what is actually installed in the environment

The pytest DAG integrity tests remain as the runtime backstop for anything static analysis cannot see: dynamic attribute assignment, conditional imports, `__all__` manipulation, and other patterns that only reveal themselves when code actually executes.

---

## Pattern 1: Self-Contained Team

One team, one repo, both modules and DAGs.

### Repository Structure

```
my-team-dags/
├── dags/
│   ├── __init__.py
│   ├── ingest_customers.py
│   └── process_orders.py
├── modules/
│   ├── __init__.py
│   ├── transforms/
│   │   ├── __init__.py
│   │   └── normalizers.py
│   └── clients/
│       ├── __init__.py
│       └── internal_api.py
├── tests/
│   ├── conftest.py
│   ├── test_dag_integrity.py
│   ├── test_dag_structure.py
│   └── unit/
│       └── test_normalizers.py
├── Dockerfile
├── pyproject.toml
├── .gitlab-ci.yml
└── uv.lock
```

### `pyproject.toml`

```toml
[project]
name = "my-team-dags"
version = "0.1.0"
requires-python = ">=3.12"
# No runtime dependencies — the platform image provides everything

[project.optional-dependencies]
dev = [
    "pytest>=8.0",
    "pytest-mock>=3.12",
    "ruff>=0.6",
    "pyright>=1.1",
]

[tool.ruff]
line-length = 100
target-version = "py312"

[tool.ruff.lint]
select = ["E", "F", "I", "UP", "B", "SIM"]

[tool.pyright]
pythonVersion = "3.12"
venvPath = "."
venv = ".venv"

[tool.pytest.ini_options]
testpaths = ["tests"]
```

This `pyproject.toml` is for the test toolchain only. There is no `[project.dependencies]`. The `requires-python = ">=3.12"` constraint ensures the toolchain runs on the same Python version as the platform image, avoiding subtle behavioural differences between versions.

---

## Pattern 2: Shared Modules Repo, Multiple DAG Repos

A shared modules repository is maintained by one team and consumed by several DAG teams. This is the pattern that emerges when transformation logic, schema definitions, or internal API clients are genuinely cross-team concerns that shouldn't be duplicated.

### Git Submodules: The Right Tool for This Problem

Git submodules allow one repository to include a pinned reference to another. The DAG team's repository contains a `.gitmodules` file that points at the shared modules repository at a specific commit SHA. When the repo is cloned, `git submodule update --init` materialises the shared modules directory. When the shared modules team releases a new version, DAG teams update their submodule pin via a standard `git submodule update --remote` workflow and commit the updated reference — creating an explicit, reviewable record of which version of the shared modules each DAG team's image was built with.

This is meaningfully different from copying files or from runtime package installation. The shared modules are frozen at a specific commit in each DAG repo's history. A change to the shared modules cannot silently affect a DAG team's build — it requires an explicit update, which means an explicit CI run, which means the integrity tests run against the new module version before any image is built or deployed.

### Shared Modules Repository Structure

```
shared-modules/
├── transforms/
│   ├── __init__.py
│   └── normalizers.py
├── clients/
│   ├── __init__.py
│   └── internal_api.py
├── schemas/
│   ├── __init__.py
│   └── customer.py
├── tests/
│   └── unit/
│       └── test_normalizers.py
├── pyproject.toml    # Test toolchain only
├── .gitlab-ci.yml
└── uv.lock
```

The shared modules repo has its own CI pipeline that runs unit tests, Ruff, and Pyright against the platform image, using the same pattern described for DAG teams. This ensures the modules themselves are valid before any DAG team picks them up.

### DAG Repo with Submodule

```
team-alpha-dags/
├── dags/
│   ├── __init__.py
│   └── alpha_pipeline.py
├── modules/                      ← git submodule pointing at shared-modules
│   ├── transforms/
│   ├── clients/
│   └── schemas/
├── tests/
│   ├── test_dag_integrity.py
│   └── test_dag_structure.py
├── .gitmodules
├── Dockerfile
├── pyproject.toml
├── .gitlab-ci.yml
└── uv.lock
```

The `.gitmodules` file:

```ini
[submodule "modules"]
    path = modules
    url = https://gitlab.your-org.com/data-foundations/shared-modules.git
    branch = main
```

### CI: Initialising Submodules

GitLab CI does not automatically initialise submodules. You must either configure it globally or handle it in the `before_script`. The cleanest approach is the global variable:

```yaml
variables:
  PLATFORM_IMAGE: registry.your-org.com/platform/airflow-base:2.10.2-v2.1
  GIT_SUBMODULE_STRATEGY: recursive   # Clone and initialise all submodules
  GIT_SUBMODULE_DEPTH: 1              # Shallow clone submodules for speed
```

With `GIT_SUBMODULE_STRATEGY: recursive`, GitLab CI automatically runs `git submodule update --init --recursive` before every job. The `modules/` directory is populated with the pinned commit's content before any script runs. No changes to individual job scripts needed.

If your submodule repository requires authentication (it almost certainly does in a private GitLab organisation), configure it via the project's CI/CD settings under **Settings → CI/CD → General pipelines → Git submodules**. GitLab can inject credentials automatically for submodules hosted on the same instance.

### Updating the Submodule Pin

When the shared modules team releases changes, a DAG team updates their pin:

```bash
# Update to latest on the tracked branch
git submodule update --remote modules

# Review what changed
git diff modules

# Commit the updated reference
git add modules
git commit -m "chore: update shared-modules to abc1234"
git push
```

This opens a normal MR. CI runs the integrity tests against the new module version. If anything breaks — an import path changed, a function signature changed — the tests catch it before the image is built.

---

## Pattern 3: Shared Modules, Combined DAG Bundle

Multiple teams contribute DAGs that share the same modules, and those DAGs need to be deployed together into a single Airflow environment. A bundle repository aggregates everything via submodules and produces the final Docker image.

### Bundle Repository Structure

```
airflow-bundle/
├── dags/                           ← assembled from submodule DAG dirs
├── modules/                        ← git submodule: shared-modules
├── dag-sources/
│   ├── team-alpha/                 ← git submodule: team-alpha-dags
│   │   └── dags/
│   └── team-beta/                  ← git submodule: team-beta-dags
│       └── dags/
├── tests/
│   ├── test_dag_integrity.py       ← tests the full combined DAG set
│   └── test_dag_structure.py
├── .gitmodules
├── Dockerfile
├── pyproject.toml
├── .gitlab-ci.yml
└── uv.lock
```

The `.gitmodules` file:

```ini
[submodule "modules"]
    path = modules
    url = https://gitlab.your-org.com/data-foundations/shared-modules.git
    branch = main

[submodule "dag-sources/team-alpha"]
    path = dag-sources/team-alpha
    url = https://gitlab.your-org.com/team-alpha/team-alpha-dags.git
    branch = main

[submodule "dag-sources/team-beta"]
    path = dag-sources/team-beta
    url = https://gitlab.your-org.com/team-beta/team-beta-dags.git
    branch = main
```

### Bundle Dockerfile

The bundle's Dockerfile assembles the combined DAG set from the submodule directories:

```dockerfile
ARG PLATFORM_IMAGE=registry.your-org.com/platform/airflow-base:2.10.2-v2.1
FROM ${PLATFORM_IMAGE}

USER airflow

# Copy shared modules — same source of truth as individual team repos
COPY --chown=airflow:root modules/ ${AIRFLOW_HOME}/modules/

# Assemble DAGs from all contributing teams
COPY --chown=airflow:root dag-sources/team-alpha/dags/ ${AIRFLOW_HOME}/dags/
COPY --chown=airflow:root dag-sources/team-beta/dags/ ${AIRFLOW_HOME}/dags/

ENV PYTHONPATH="${AIRFLOW_HOME}/modules:${PYTHONPATH}"

# Validate the full combined DAG set
RUN python - <<'EOF'
import sys, os
from airflow.models import DagBag

bag = DagBag(dag_folder=os.environ["AIRFLOW_HOME"] + "/dags", include_examples=False)
if bag.import_errors:
    print("DAG IMPORT ERRORS — build aborted", file=sys.stderr)
    for path, err in bag.import_errors.items():
        print(f"  {path}: {err}", file=sys.stderr)
    sys.exit(1)
print(f"OK: {len(bag.dag_ids)} DAGs verified.")
EOF
```

### Layered CI: Individual Repos First, Bundle Second

Each contributing team still has its own CI pipeline that validates their DAGs in isolation. The bundle's CI validates the combined set. This layering is important: if Team Alpha's pipeline passes but the bundle pipeline fails, the failure is at the integration boundary — likely a DAG ID collision, a PYTHONPATH conflict, or a module version mismatch between what the individual team tested against and what the bundle uses.

```yaml
# bundle .gitlab-ci.yml

variables:
  PLATFORM_IMAGE: registry.your-org.com/platform/airflow-base:2.10.2-v2.1
  GIT_SUBMODULE_STRATEGY: recursive
  GIT_SUBMODULE_DEPTH: 1
  AIRFLOW__CORE__UNIT_TEST_MODE: "true"
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: "sqlite:////tmp/airflow_bundle.db"
  AIRFLOW_HOME: "/tmp/airflow"

stages:
  - lint
  - test
  - build
  - deploy

dag-integrity-bundle:
  stage: test
  image: $PLATFORM_IMAGE
  before_script:
    - uv sync --frozen --extra dev
    - export PYTHONPATH="${CI_PROJECT_DIR}/modules:${PYTHONPATH}"
    - airflow db init
  script:
    # Populate the dags/ directory from all submodule sources
    # (alternatively handle this in the Dockerfile and test against the image)
    - mkdir -p dags
    - cp -r dag-sources/team-alpha/dags/. dags/
    - cp -r dag-sources/team-beta/dags/. dags/
    - uv run pytest tests/ -v --tb=long --junitxml=bundle-report.xml
  artifacts:
    reports:
      junit: bundle-report.xml
    when: always
```

### DAG ID Collision Detection

When multiple teams contribute DAGs to a single environment, DAG ID collisions become a real risk. Two teams independently naming a DAG `process_orders` will cause one to silently shadow the other. Add a test for this:

```python
# In the bundle's tests/test_dag_structure.py

def test_no_dag_id_collisions():
    """
    Multiple teams contributing DAGs to a single environment can collide
    on DAG IDs. Airflow will silently load only one of them.
    This test fails fast on any collision.
    """
    from pathlib import Path
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(Path(__file__).parent.parent / "dags"),
                 include_examples=False)

    # Track which file each DAG ID came from
    seen = {}
    for dag_id, dag in bag.dags.items():
        source = dag.fileloc
        if dag_id in seen:
            pytest.fail(
                f"DAG ID collision: '{dag_id}' is defined in both:\n"
                f"  {seen[dag_id]}\n"
                f"  {source}\n"
                f"Prefix DAG IDs with a team namespace, e.g. 'team_alpha__process_orders'"
            )
        seen[dag_id] = source
```

Enforce a naming convention in individual team pipelines to prevent this from ever reaching the bundle:

```python
@pytest.mark.parametrize("dag", _load_dags(), ids=lambda d: d.dag_id)
def test_dag_id_has_team_prefix(dag):
    """
    All DAG IDs must be prefixed with the team namespace.
    This prevents collisions when multiple teams deploy to the same environment.
    Expected format: team_name__dag_name (double underscore separator)
    """
    assert dag.dag_id.startswith("team_alpha__"), (
        f"DAG ID '{dag.dag_id}' must start with 'team_alpha__'.\n"
        f"Use the format: team_alpha__<descriptive_name>"
    )
```

---

## Pattern 4: Multiple Independent Teams, One Environment

Teams whose DAGs don't share modules but deploy to the same Airflow environment each maintain a completely independent repository and CI pipeline. The platform team (or a designated bundle owner) maintains the aggregation repo that combines their images.

This is architecturally similar to Pattern 3 but simpler internally — no shared modules submodule, just DAG submodules. The DAG ID collision test in the bundle is the primary integration concern.

---

## The DAG Integrity Test Suite

This applies to every pattern. The tests run inside the platform image in CI, giving them access to all platform libraries.

### `tests/test_dag_integrity.py`

```python
"""
DAG import and integrity tests.

Runs inside the platform base image in CI. The environment here is identical
to what runs in production. A passing test means the DAG will parse. A failing
test means it will not.

Most common failures:
  - platform_libs import: operator or hook renamed/removed in the current image.
    Check the platform team's image changelog.
  - modules import: missing file, missing __init__.py, or PYTHONPATH not set.
  - Typo in an import statement (Ruff doesn't catch these for installed packages; Pyright does, but only statically — this test catches the rest at runtime).
"""

import importlib.util
from pathlib import Path

import pytest
from airflow.models import DagBag

DAG_FOLDER = Path(__file__).parent.parent / "dags"
DAG_FILES = sorted(f for f in DAG_FOLDER.glob("*.py") if not f.name.startswith("_"))


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAG_FOLDER), include_examples=False)


def test_no_import_errors(dagbag):
    """
    The single most important test. If this fails, the named DAGs will
    not be loaded by the Scheduler in production.
    """
    assert dagbag.import_errors == {}, (
        "DAG import errors detected:\n\n"
        + "\n".join(
            f"  {path}:\n    {err}"
            for path, err in dagbag.import_errors.items()
        )
    )


def test_dag_bag_is_not_empty(dagbag):
    assert len(dagbag.dag_ids) > 0, (
        "No DAGs loaded. Check DAG_FOLDER and PYTHONPATH."
    )


@pytest.mark.parametrize("dag_file", DAG_FILES, ids=lambda p: p.name)
def test_dag_file_importable(dag_file):
    """
    Belt-and-suspenders import check. Produces precise error messages
    that identify exactly which module is missing and why.
    """
    spec = importlib.util.spec_from_file_location("_dag_test", dag_file)
    module = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(module)
    except ImportError as e:
        pytest.fail(
            f"\nDAG '{dag_file.name}' failed to import.\n\n"
            f"  Error: {e}\n\n"
            f"  If this is a platform_libs import: the API may have changed in\n"
            f"  the current image. Check the platform team's changelog and verify\n"
            f"  your PLATFORM_IMAGE pin matches what's deployed.\n\n"
            f"  If this is a modules/ import: check that the file exists,\n"
            f"  all parent directories have __init__.py, and that PYTHONPATH\n"
            f"  is set correctly in CI and in the Dockerfile ENV.\n"
        )
    except Exception as e:
        pytest.fail(
            f"DAG '{dag_file.name}' raised {type(e).__name__} during import: {e}"
        )
```

### `tests/test_dag_structure.py`

```python
"""Convention tests. Run after integrity tests — skip if imports are broken."""

import re
from pathlib import Path

import pytest
from airflow.models import DagBag

DAG_FOLDER = Path(__file__).parent.parent / "dags"


def _load_dags():
    bag = DagBag(dag_folder=str(DAG_FOLDER), include_examples=False)
    if bag.import_errors:
        pytest.skip("Skipping structure tests: fix import errors first")
    return list(bag.dags.values())


@pytest.mark.parametrize("dag", _load_dags(), ids=lambda d: d.dag_id)
def test_dag_has_tags(dag):
    assert dag.tags, (
        f"DAG '{dag.dag_id}' has no tags. Add at least a team tag:\n"
        f"  tags=['team:alpha', 'domain:customers']"
    )


@pytest.mark.parametrize("dag", _load_dags(), ids=lambda d: d.dag_id)
def test_dag_catchup_disabled(dag):
    """
    Airflow's default is catchup=True — it will schedule a run for every
    missed interval since start_date. Almost always wrong. Set explicitly.
    """
    assert dag.catchup is False, (
        f"DAG '{dag.dag_id}': set catchup=False explicitly."
    )


@pytest.mark.parametrize("dag", _load_dags(), ids=lambda d: d.dag_id)
def test_dag_id_is_snake_case(dag):
    assert re.match(r'^[a-z][a-z0-9_]*$', dag.dag_id), (
        f"DAG ID '{dag.dag_id}' must be snake_case."
    )
```

---

## The Full GitLab CI Pipeline (Pattern 1 / Pattern 2 DAG Repo)

```yaml
variables:
  PLATFORM_IMAGE: registry.your-org.com/platform/airflow-base:2.10.2-v2.1
  # Initialise submodules automatically — harmless if there are none
  GIT_SUBMODULE_STRATEGY: recursive
  GIT_SUBMODULE_DEPTH: 1
  AIRFLOW__CORE__UNIT_TEST_MODE: "true"
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: "sqlite:////tmp/airflow_ci.db"
  AIRFLOW_HOME: "/tmp/airflow"

stages:
  - lint
  - static-analysis
  - test
  - build
  - deploy

# All CI jobs run inside the platform image.
# uv is pre-installed in the platform image — no bootstrap step needed.
# PYTHONPATH is set consistently with the Dockerfile ENV and dev git-sync.

.ci_base: &ci_base
  image: $PLATFORM_IMAGE
  before_script:
    - uv sync --frozen --extra dev
    - export PYTHONPATH="${CI_PROJECT_DIR}/modules:${PYTHONPATH}"

# ─── Lint ─────────────────────────────────────────────────────────────────────

ruff-check:
  stage: lint
  <<: *ci_base
  script:
    - uv run ruff check dags/ modules/ tests/
  rules:
    - if: '$CI_PIPELINE_SOURCE == "merge_request_event"'
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'

ruff-format:
  stage: lint
  <<: *ci_base
  script:
    - uv run ruff format --check dags/ modules/ tests/
  rules:
    - if: '$CI_PIPELINE_SOURCE == "merge_request_event"'
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'

# ─── Static analysis ────────────────────────────────────────────
# Pyright inspects the installed package structure on disk inside the platform
# image. It catches broken import paths and removed names even in untyped
# packages — the gap that Ruff cannot cover.

pyright:
  stage: static-analysis
  <<: *ci_base
  script:
    - uv run pyright dags/ modules/
  rules:
    - if: '$CI_PIPELINE_SOURCE == "merge_request_event"'
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'

# ─── Tests ────────────────────────────────────────────────────────────────────

.test_base: &test_base
  <<: *ci_base
  before_script:
    - uv sync --frozen --extra dev
    - export PYTHONPATH="${CI_PROJECT_DIR}/modules:${PYTHONPATH}"
    - airflow db init

unit-tests:
  stage: test
  <<: *test_base
  script:
    - uv run pytest tests/unit/ -v --tb=short --junitxml=unit-report.xml
  artifacts:
    reports:
      junit: unit-report.xml
    when: always
  rules:
    - if: '$CI_PIPELINE_SOURCE == "merge_request_event"'
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'

# Current platform image — must pass to proceed
dag-integrity-current:
  stage: test
  <<: *test_base
  script:
    - uv run pytest
        tests/test_dag_integrity.py
        tests/test_dag_structure.py
        -v --tb=long --junitxml=dag-report-current.xml
  artifacts:
    reports:
      junit: dag-report-current.xml
    when: always
  rules:
    - if: '$CI_PIPELINE_SOURCE == "merge_request_event"'
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'

# Next platform image — informational during upgrade transition.
# Activate when the platform team announces an upcoming release.
# Deactivate (or promote to current) once all environments have migrated.
dag-integrity-next:
  stage: test
  image: registry.your-org.com/platform/airflow-base:2.11.0-v1.0
  before_script:
    - uv sync --frozen --extra dev
    - export PYTHONPATH="${CI_PROJECT_DIR}/modules:${PYTHONPATH}"
    - airflow db init
  variables:
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: "sqlite:////tmp/airflow_next.db"
    AIRFLOW_HOME: "/tmp/airflow_next"
  script:
    - uv run pytest
        tests/test_dag_integrity.py
        tests/test_dag_structure.py
        -v --tb=long --junitxml=dag-report-next.xml
  allow_failure: true
  artifacts:
    reports:
      junit: dag-report-next.xml
    when: always
  rules:
    - if: '$CI_PIPELINE_SOURCE == "merge_request_event"'
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'

# ─── Build ────────────────────────────────────────────────────────────────────

build-image:
  stage: build
  image: docker:27
  services:
    - docker:27-dind
  variables:
    IMAGE_TAG: $CI_REGISTRY_IMAGE:$CI_COMMIT_SHORT_SHA
  script:
    - docker login -u $CI_REGISTRY_USER -p $CI_REGISTRY_PASSWORD $CI_REGISTRY
    - docker build
        --build-arg PLATFORM_IMAGE=$PLATFORM_IMAGE
        -t $IMAGE_TAG .
    - docker push $IMAGE_TAG
  rules:
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'
  needs:
    - ruff-check
    - ruff-format
    - pyright
    - unit-tests
    - dag-integrity-current   # Only the current image gates the build

# ─── Deploy ───────────────────────────────────────────────────────────────────

deploy-staging:
  stage: deploy
  image: bitnami/kubectl:latest
  script:
    - kubectl set image deployment/airflow-worker
        airflow-worker=$CI_REGISTRY_IMAGE:$CI_COMMIT_SHORT_SHA
        -n airflow-staging
  environment:
    name: staging
  rules:
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'
  needs: ["build-image"]

deploy-production:
  stage: deploy
  image: bitnami/kubectl:latest
  script:
    - kubectl set image deployment/airflow-worker
        airflow-worker=$CI_REGISTRY_IMAGE:$CI_COMMIT_SHORT_SHA
        -n airflow-production
  environment:
    name: production
  when: manual
  rules:
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'
  needs: ["deploy-staging"]
```

---

## The Dockerfile

The Dockerfile is intentionally minimal. There is no `pip install`, no `uv sync`, no package management of any kind. The platform image provides the entire Python environment.

```dockerfile
# Never FROM apache/airflow directly.
# The platform image is the only sanctioned base for DAG team images.
ARG PLATFORM_IMAGE=registry.your-org.com/platform/airflow-base:2.10.2-v2.1
FROM ${PLATFORM_IMAGE}

USER airflow

# Copy modules first — these change less frequently than DAGs,
# so putting them before the DAG COPY improves layer cache hit rates.
COPY --chown=airflow:root modules/ ${AIRFLOW_HOME}/modules/

# Copy DAG files
COPY --chown=airflow:root dags/ ${AIRFLOW_HOME}/dags/

# PYTHONPATH must match what's set in CI before_script and in dev git-sync.
# If these three are not consistent, a DAG can pass CI but fail in the image.
ENV PYTHONPATH="${AIRFLOW_HOME}/modules:${PYTHONPATH}"

# Final validation: parse all DAGs inside the actual image environment.
# Redundant with CI — deliberately so. Catches PYTHONPATH mismatches,
# accidentally excluded files, or any other gap between CI and the image.
# A broken image cannot be pushed.
RUN python - <<'EOF'
import sys, os
from airflow.models import DagBag

bag = DagBag(
    dag_folder=os.environ["AIRFLOW_HOME"] + "/dags",
    include_examples=False
)

if bag.import_errors:
    print("=" * 60, file=sys.stderr)
    print("DAG IMPORT ERRORS — image build aborted", file=sys.stderr)
    print("=" * 60, file=sys.stderr)
    for path, err in bag.import_errors.items():
        print(f"\n  {path}:\n    {err}", file=sys.stderr)
    sys.exit(1)

print(f"OK: {len(bag.dag_ids)} DAG(s) verified.")
for dag_id in sorted(bag.dag_ids):
    print(f"  - {dag_id}")
EOF
```

The `ENV PYTHONPATH` line deserves attention. All three of the following must set `PYTHONPATH` to point at `modules/` in the same way:

- The CI `before_script` (`export PYTHONPATH="${CI_PROJECT_DIR}/modules:${PYTHONPATH}"`)
- The Dockerfile (`ENV PYTHONPATH="${AIRFLOW_HOME}/modules:${PYTHONPATH}"`)
- The dev git-sync Helm values (`extraEnv: PYTHONPATH: /git/repo/modules`)

If these diverge, a DAG can pass CI but fail in the built image, or pass in the image but fail in development. The `test_dag_file_importable` test in CI validates the CI path. The `RUN python` step in the Dockerfile validates the image path. Both need to be green.

---

## Development: Git-Sync Against a Feature Branch

For local iteration, rebuilding a Docker image on every DAG change is too slow. Git-sync solves this: a sidecar container polls a git repository and writes the latest files into a volume that Airflow reads from.

```yaml
# values-dev.yaml — Helm values for the development AKS environment
dags:
  persistence:
    enabled: false
  gitSync:
    enabled: true
    repo: https://gitlab.your-org.com/team-alpha/team-alpha-dags.git
    branch: feature/my-feature-branch
    rev: HEAD
    depth: 1
    period: 30s
    subPath: "dags"
    credentialsSecret: git-sync-gitlab-token

workers:
  image:
    repository: registry.your-org.com/platform/airflow-base
    tag: "2.10.2-v2.1"
  extraEnv:
    - name: PYTHONPATH
      # git-sync typically clones into /git/repo — verify the mount path
      # in your Helm chart version and adjust accordingly
      value: "/git/repo/modules:${PYTHONPATH}"
```

The workers run the plain platform base image. DAG files arrive via git-sync. The `modules/` directory is in the same synced repo, and `PYTHONPATH` points at it. The Python environment in development is exactly what runs in production — the platform image and nothing else.

### Git-Sync with Submodules

If `modules/` is a git submodule, git-sync needs to be configured to initialise submodules after cloning. The `k8s.gcr.io/git-sync` container supports this via the `--submodules` flag:

```yaml
gitSync:
  enabled: true
  repo: https://gitlab.your-org.com/team-alpha/team-alpha-dags.git
  branch: feature/my-feature-branch
  subPath: "dags"
  extraArgs:
    - "--submodules=recursive"
  credentialsSecret: git-sync-gitlab-token
```

Note that git-sync's submodule support requires the credentials secret to also have access to the submodule repository. If the shared modules repo is in a different GitLab group, the credential (typically a deploy token or personal access token) must have read access to both.

---

## Higher Environments: Images All the Way Down

Staging and production use Docker images exclusively. No git-sync, no mounted volumes, no shared filesystems.

When an MR merges to `main`, CI builds the image, the embedded DagBag validation runs inside the build, and the image is pushed tagged with the commit SHA. Staging deploys automatically. Production is a manual trigger.

For bundle repositories (Pattern 3), the pipeline additionally needs to handle submodule updates. A practical approach is to trigger the bundle's CI pipeline automatically when any contributing DAG repo merges to its main branch:

```yaml
# In team-alpha-dags .gitlab-ci.yml — trigger the bundle pipeline on merge
trigger-bundle-rebuild:
  stage: deploy
  trigger:
    project: platform/airflow-bundle
    branch: main
    strategy: depend
  rules:
    - if: '$CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'
  needs: ["build-image"]
```

This creates a chain: Team Alpha merges → their image builds → bundle pipeline is triggered → bundle pulls the latest submodule reference for team-alpha → bundle image is built and validated → staging deploys.

**Rollback** at any point is `kubectl set image` with a previous SHA. For bundle deployments, rolling back means rolling back the bundle image — all teams' DAGs roll back atomically, which is the correct behaviour.

---

## Why Azure File Share is the Wrong Answer

The Azure File Share pattern comes up in every organisation that already has Azure infrastructure: mount a share as the DAGs folder, developers write files to it, Airflow picks them up. No pipeline needed. It feels easy.

In the context of a platform-image model and multi-team ownership, it's even more specifically wrong than it would be in a simpler setup.

**It completely bypasses the import validation pipeline.** The entire point of CI is to verify that DAGs import correctly against the current platform image. A developer who copies a file to a File Share has skipped Ruff, Pyright, pytest, and the embedded Dockerfile validation. The Scheduler will attempt to parse a file that has never been verified against the running environment.

**The Python environment and the DAG files are fully decoupled.** When the platform team ships a new base image with a renamed operator, all DAGs on the File Share that reference the old name start failing simultaneously — with no warning, no CI run, and no rollback path. The image and the share are updated by entirely different processes with no coordination between them.

**Multi-team ownership becomes invisible.** With a File Share, there's no record of which team owns which DAG file, when it was last updated, whether it was reviewed, or what version of the shared modules it was written against. A git repository gives you all of this by default.

**DAG ID collisions have no prevention mechanism.** Two teams writing to the same share can introduce a DAG ID collision that causes one team's DAG to silently shadow another's. With repository-based CI, the collision tests described above catch this before deployment.

**Partial writes cause Scheduler confusion.** Writing a Python file to a network share is not atomic. The Scheduler may parse an incomplete file during a write, log a confusing error, and cache a broken DAG state that persists after the write completes.

**Rollback is a manual operation under pressure.** A rollback via File Share means manually finding and restoring a previous version of one or more files. A rollback via Docker image is `kubectl set image` with a previous SHA — one command, immediate effect on pod restart.

The desire for a fast deployment path is legitimate. Git-sync in development satisfies it. For production, the Docker image build takes a few minutes and provides everything the File Share approach gives up.

---

## Putting It All Together

The lifecycle from a developer's keyboard to a production Airflow environment, regardless of which ownership pattern applies:

1. **Developer writes or edits DAGs and modules.** They run `PYTHONPATH=./modules pytest tests/test_dag_integrity.py` locally for immediate feedback.

2. **Developer pushes to a feature branch.** Git-sync (with submodule support if needed) picks up the change in the dev AKS environment within 30 seconds. The developer verifies the DAG in the Airflow UI, running against the real platform base image.

3. **Developer opens a merge request.** CI runs: Ruff lint and format check, Pyright import resolution (both inside the platform image), unit tests, and DAG integrity tests against the current platform image. If a `next` image job is active during an upgrade cycle, its results are visible as informational without blocking the MR.

4. **MR is merged to main.** CI builds the Docker image extending the platform base. The embedded DagBag validation runs. The image is pushed tagged with the commit SHA.

5. **Staging deploys automatically.** For bundle repos, the contributing team's merge triggers the bundle pipeline, which updates its submodule reference and rebuilds.

6. **Production deploys manually** using the same image SHA that passed staging.

7. **During an upgrade**, the `dag-integrity-next` job runs in parallel on every MR across every DAG team, giving organisation-wide advance warning of compatibility issues before a single environment is migrated.

---

## Summary

| Principle | What it looks like in practice |
|---|---|
| Platform image is the contract | DAG teams never install Airflow or providers; they extend the platform image |
| Test inside the platform image | CI jobs use `image: $PLATFORM_IMAGE` — Airflow and platform libs are already there |
| Pin to the deployed image version | `PLATFORM_IMAGE` variable must match what runs in production |
| Test against both images during upgrades | `dag-integrity-next` with `allow_failure: true` gives early warning without blocking |
| Git submodules for shared modules | Explicit version pinning, reviewable updates, reproducible builds |
| Git submodules for bundle repos | Multiple teams' DAGs composed into a single image with full collision detection |
| PYTHONPATH must be consistent | CI `before_script`, Dockerfile `ENV`, and dev git-sync must all agree |
| DAGs baked into the image for staging and production | Atomicity, version history, real rollback |
| Git-sync for development only | Fast iteration against the real platform environment |
| No Azure File Share | Bypasses all validation, decouples environment from code, no rollback story |

The pipeline pays for itself the first time it catches a broken platform operator import before it reaches the Scheduler — and again at the first major platform image upgrade, when the `dag-integrity-next` job tells every DAG team exactly what needs to change weeks before migration day.
