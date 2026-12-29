# Contributing to nf-gc

Thank you for your interest in contributing to `nf-gc`. Contributions should keep the plugin small, conservative, and explicit about filesystem behavior.

For bug reports and feature proposals, see [docs/issues.md](docs/issues.md). If you plan to change retention or deletion semantics, open an issue first to align on the safety boundary.

## Set up the development environment

The repository uses a repo-local, pinned toolchain under `.tools/` so development does not depend on host Java, Nextflow, or nf-test installations:

```bash
git clone https://github.com/<your-username>/nf-gc.git
cd nf-gc

./scripts/bootstrap-dev.sh
source scripts/env.sh
```

`bootstrap-dev.sh` downloads and checksum-verifies Eclipse Temurin JDK `21.0.12+8`, Nextflow `26.04.0`, `26.04.9`, and `26.10.9`, and `nf-test 0.9.5` without `sudo` or system package managers (Linux and macOS on x86_64 and arm64). Pass specific versions to install a subset (for example, `./scripts/bootstrap-dev.sh 26.10.9`).

`scripts/env.sh` configures `JAVA_HOME`, `NXF_VER`, `NXF_HOME` (repo-local `.nxf/`), and `PATH`. The default runtime is `26.10.9`; switch runtimes with:

```bash
NF_GC_NEXTFLOW_VERSION=26.04.9 source scripts/env.sh
```

Docker is not required for Gradle/Spock or synthetic `nf-test` runs.

## Build and test

Run fast unit/Spock tests:

```bash
./gradlew test
```

Run the full default check (Gradle tests, plugin build/install, semantic tests, and dual-mode regression tests on the default Nextflow runtime):

```bash
./scripts/test.sh
```

Optional parallel sharding for faster local runs:

```bash
NF_GC_TEST_SHARDS=4 ./scripts/test.sh
```

Run the full supported Nextflow compatibility matrix before opening a pull request that touches runtime hooks, DAG analysis, or lifecycle logic:

```bash
./scripts/test.sh 26.04.0 26.04.9 26.10.9
```

To iterate on a single `nf-test` file after `./gradlew assemble installPlugin`:

```bash
nf-test test tests/regression/topology.nf.test
nf-test test tests/regression/topology.nf.test --profile process
```

See [tests/testing.md](tests/testing.md) for the behavioral contract and test layers.

## Repository layout

```text
src/main/groovy/   Plugin implementation
src/test/groovy/   Gradle/Spock unit tests
tests/             Synthetic workflows, nf-test suites, and test specification
scripts/           Repo-local toolchain bootstrap and test runners
docs/              Issue reporting guide and architecture diagram
```

## Engineering guidelines

- **Safety first:** deletion is irreversible. Unknown ownership or retention must resolve to `KEEP`; liveness uncertainty must fall back to a coarser safe boundary. Any change that relaxes retention or widens deletion requires explicit justification and coverage across both `artifact` and `process` modes where applicable.
- **Test-first contract:** express behavior changes in `tests/` and [tests/testing.md](tests/testing.md), and include a minimal regression test for bug fixes.
- **Supported APIs and compatibility:** prefer supported Nextflow plugin APIs over internal implementation details, avoid silent fallbacks when a safe outcome or explicit failure can be stated directly, and preserve compatibility across the supported Nextflow window (`>=26.04.0`, compiled against `26.04.0`).

## Opening a pull request

- Keep each PR focused on one concern without mixing unrelated refactors into behavior changes.
- Update [README.md](README.md) when user-visible behavior, configuration, or telemetry changes.
- Verify `./scripts/test.sh` passes (and `./scripts/test.sh 26.04.0 26.04.9 26.10.9` for runtime, DAG, or lifecycle changes).
- In the PR description, explain what changed, why, any retention/safety impact, and which test commands were run.
