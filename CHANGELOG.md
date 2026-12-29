# Changelog

All notable changes to `nf-gc` are documented in this file.

## 0.5.0 - 2026-12-29

### Added

- Added per-run GC event trace output (`nf-gc-trace-<runName>.tsv`), enabled by default via `nfGc.trace = true` with optional local directory override `nfGc.trace_dir` (defaults to the launch directory). The 14-column TSV streams live and counterfactual peak-disk metrics (`live_tracked_bytes`, `live_owned_bytes`, `cumulative_owned_bytes`, `lifetime_ms`, `phase`, `route`, `reason`, `path`) with lazy `CREATE_NEW` collision-safe opening and fail-open I/O, deduplicating physical bytes across large directories (`>4096` entries), overlapping outputs, and hardlinked siblings.
- Added an always-on single-line end-of-run peak-disk summary via Nextflow's console-visible `nextflow.gc` logger (visible in both terminal output and `.nextflow.log`, respecting `-q` and `-ansi-log`, and suppressed on `inspect`/`-preview`/compile failures).
- Documented `nf-gc`'s forward-only rolling 3-family stable Nextflow support policy in `README.md`.

### Changed

- Updated the pinned Nextflow 26.10 runtime and default development runtime to `26.10.9` (test matrix: `26.04.0`, `26.04.9`, and `26.10.9`; the plugin still compiles against and requires `>=26.04.0`).
- Expanded the functional regression suite to execute in both `artifact` and `process` modes, and added opt-in local test sharding (`NF_GC_TEST_SHARDS`) and offline JVM test flags.
- Verified and uploaded `nf-gc-trace-*.tsv` in the `nf-core/rnaseq` acceptance workflow.

### Fixed

- Retained upstream owned artifacts referenced through symlinks inside declared directory outputs or staged inside enclosing directory outputs.
- Hardened lifecycle, retry/failure, cache, pass-through lineage, graph-leaf, and symlink/directory retention boundaries, and fixed registry state cleanup and trace I/O edge cases.

## 0.4.0 - 2026-12-01

### Added

- Added support for Nextflow 26.10. Workflow outputs are resolved from `Session.getOutputs()` on 26.04 and from the entry workflow on 26.10; when neither surface resolves, task outputs are kept.
- Added typed-process (`nextflow.enable.types`) support: typed inputs, outputs, nested `Path` values in collections and records, input Paths re-emitted as their upstream `Path` (staged ones, Nextflow 26.04.0 task paths, and unstaged ones carried in maps, records and tuples), and typed `topic:` declarations map to the same concrete-Path ownership, retention, and reclamation model.
- Added typed-process semantic contracts for both clocks and a test matrix over Nextflow `26.04.0`, `26.04.9`, and `26.10.7` with checksum-verified repository-local runtimes.

### Changed

- On Nextflow 26.04, whose DAG omits typed queue-input edges, a run with such an input holds every candidate Path until the successful global flow seal.
- A typed process that declares a `topic:` may re-emit any input Path through it, so its input Paths are held until the successful global flow seal.
- The default development runtime is Nextflow `26.10.7`; the plugin still compiles against and requires `26.04.0`.
- The `nf-core/rnaseq` acceptance workload runs on Nextflow `26.10.7` for pull requests and on `26.04.9` and `26.10.7` for release tags; releases require both the test matrix and acceptance to pass.

## 0.3.0 - 2026-09-20

### Added

- Added concrete-`Path` liveness for artifact mode, including task reservations, pass-through lineage, and generic runtime route sealing without operator-name interpretation.
- Added deterministic semantic coverage plus a pinned Nextflow `26.04.6` / `nf-core/rnaseq 3.26.0` acceptance matrix for `process + link`, `artifact + link`, and `artifact + copy`.

### Changed

- Changed the default `gc_mode` from `process` to `artifact`; artifact mode is now the recommended normal-use policy.
- Unified detection, ownership, retention, provenance, and deletion around the same concrete artifact model. `artifact` and `process` now differ only in reclamation timing.
- Reworked `process` mode to keep Path/output-port identity and wait on only the relevant producer/consumer process boundaries instead of coupling unrelated sibling outputs.
- Made exact workflow-output protection Path-specific; derived, opaque, or otherwise unresolved demand remains conservative.
- Hardened publication semantics: synchronous hard-link publication is preferred for peak-disk reduction, while asynchronous copy-family publication is reconciled conservatively from Nextflow publication events.
- Strengthened ownership and retention safety for staged directory descendants, pass-through outputs, overlapping output trees, symlink aliases/backings, operator-backed demand, and `topic:` outputs.
- Moved repository developer entry points to `scripts/env.sh` and `scripts/test.sh`.

## 0.2.0 - 2026-09-15

### Added

- Public `nfGc.gc_mode` policy selection with `process` as the backward-compatible default and `artifact` as the second accepted policy value.
- A single workflow-start INFO log reporting the resolved GC mode and whether the default `process` policy was selected because no mode was configured.
- Formal Nextflow `ConfigScope` registration for `nfGc.gc_mode`, eliminating unrecognized-option warnings while preserving runtime validation and defaults.
- Output-port-aware `artifact` reclamation that closes each producer output port against only its own downstream consumer processes while retaining process-level safety within the port.
- Deterministic output-port graph/closure tests plus functional coverage for independent sibling ports, same-port fan-out, and RNA-seq-like multi-output topology.

## 0.1.0 - 2026-09-02

Initial public release.

### Added

- Conservative in-run garbage collection for eligible Nextflow task outputs.
- Process-level dependency closure with artifact-level ownership and retention classification.
- Artifact-level `publishDir` protection, including nf-core-style synchronous link-family `saveAs` handling without re-running user closures.
- Conservative retention for cached, failed, terminal, workflow-output, target-directory, disabled-publication, async-`saveAs`, and otherwise ambiguous artifacts.
- Staged-input and pass-through protection so external or re-emitted upstream artifacts are not reclaimed prematurely.
- Recursive directory deletion that does not follow symbolic links.
- A 43-case functional regression suite covering lifecycle, ownership, publication, topology, workflow-output safety, and RNA-seq-like workflows.
- Integration validation against `nf-core/rnaseq 3.26.0` using its official test profile.
