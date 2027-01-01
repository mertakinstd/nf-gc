<h1 align="center">nf-gc</h1>

<p align="center"><strong>Lifecycle-aware garbage collection for Nextflow work artifacts.</strong></p>

`nf-gc` reclaims eligible intermediate outputs from a Nextflow work directory while the workflow is still running. Its core entity is always a concrete `Path`: ownership, output provenance, downstream demand, publication, workflow-output retention, and deletion are tracked per artifact. The GC mode changes only the clock used to decide when that artifact is dead.

<p align="center">
  <img src="docs/diagram.svg" alt="nf-gc artifact lifecycle" width="1100">
</p>

`artifact` is the default and recommended mode. `process` uses the same artifact tracking and retention model, but reclaims at process-level boundaries. Unknown ownership or retention resolves to KEEP; liveness uncertainty falls back to a coarser safe boundary.

## Get Started

Enable the plugin in `nextflow.config`:

```groovy
plugins {
    id 'nf-gc@0.5.0'
}
```

No nf-gc-specific configuration is required. Available options under `nfGc`:

| Option | Default | Description |
| --- | --- | --- |
| `gc_mode` | `'artifact'` | Liveness clock: `'artifact'` (per-Path last-use) or `'process'` (process boundaries) |
| `trace` | `true` | Stream per-run GC events and peak-disk metrics to `nf-gc-trace-<runName>.tsv` |
| `trace_dir` | launch dir | Optional local output directory for the trace TSV |

```groovy
nfGc {
    gc_mode = 'artifact'
    trace = true
    // trace_dir = "${params.outdir}/pipeline_info"
}
```

Use the coarser process clock explicitly when desired, or disable the per-run trace TSV while keeping the end-of-run summary log:

```groovy
nfGc {
    gc_mode = 'process'
    trace = false
}
```

Both modes use the same concrete-Path detection and deletion model. On an exact direct route, `artifact` mode can reclaim a one-to-one intermediate after its concrete consumer task completes; an exact unused terminal output can be reclaimed at producer-task completion; fan-out and pass-through Paths stay live only while their concrete lineage can still require them. In `process` mode, those same Paths wait for the corresponding producer/consumer process boundaries. Sibling output ports do not keep one another alive simply because they share a producer.

Routes that pass through operators are not interpreted by operator name. nf-gc uses runtime route closure when Nextflow exposes a safe proof; topic-backed, opaque, or otherwise unprovable demand remains conservative and may require the successful global flow seal.

Typed processes (`nextflow.enable.types`) use the same model. Nextflow 26.04 omits typed queue-input edges from its DAG, so on 26.04 a run with such an input keeps its candidate Paths until the successful global flow seal; on 26.10 typed intermediates are reclaimed at their concrete consumer boundaries.

## Usage

Run a pipeline normally with the plugin configured, or select it from the command line:

```bash
nextflow run main.nf -plugins nf-gc@0.5.0
```

### Trace and peak-disk summary

At workflow completion, nf-gc always logs a single summary line through Nextflow's console-visible `nextflow.gc` logger (shown in both terminal output and `.nextflow.log`, respecting `-q` and `-ansi-log`):

```text
nf-gc (mode=artifact): reclaimed 14.2 GB (42 deleted: 38 mid-run, 4 at completion; 6 kept) | peak live 3.1 GB vs 17.3 GB without GC (-82.1%) | trace: nf-gc-trace-furious_turing.tsv
```

When `nfGc.trace = true` (the default), nf-gc also streams one pure TSV file per run named `nf-gc-trace-<runName>.tsv` in the launch directory—or in `nfGc.trace_dir` when set (must be a local filesystem path). The file is opened lazily on the first artifact event using `CREATE_NEW` (appending `.2`, `.3`, ... if a run name collides in a shared directory), so `nextflow inspect`, `-preview`, and compile failures create no trace file. All trace I/O is fail-open: an unwritable directory logs a warning and disables trace writing without interrupting GC or workflow execution.

Each row records 14 tab-separated columns:

```text
timestamp   event (TRACKED|KEPT|DELETED|MISSING|FAILED)   process   task_id   task_name
phase (mid_run|flow_complete)   route   bytes   live_tracked_bytes   live_owned_bytes
cumulative_owned_bytes   lifetime_ms   reason   path
```

From this single file you can reconstruct the full live disk footprint curve, peak reduction against the no-GC counterfactual (`cumulative_owned_bytes`), per-process reclamation totals, and artifact lifetimes. Byte accounting measures owned artifacts produced during the current run without double-counting overlapping or hardlinked outputs; cached `-resume` tasks are not walked.

### Publication and peak disk

For the lowest peak disk usage, prefer `publishDir mode: 'link'` when the work and results paths are on the same filesystem. Hard-link publication does not duplicate the payload and gives nf-gc synchronous publication evidence. `copy` and `copyNoFollow` create independent result payloads and Nextflow publishes them asynchronously, so unresolved `saveAs` decisions may keep candidate work artifacts alive until successful flow completion. `symlink` and `rellink` also avoid payload duplication, but the published entry remains dependent on its work-directory backing target.

nf-gc never re-runs a user `saveAs` closure. It uses Nextflow's `FilePublishEvent` evidence instead. With normal fail-on-error publication, a successful flow completion can safely resolve deferred async candidates after the publication pool has drained; when publication failures are configured as non-fatal, absence of a publish event remains ambiguous and the source is kept. On Nextflow 26.10, a link-mode `publishDir` whose `saveAs` redirects a file to another filesystem or under `/fusion/s3/` is copied asynchronously and nf-gc may delete the source before the copy finishes; use `mode: 'copy'` there.

## Nextflow compatibility

`nf-gc` requires Nextflow `26.04.0` or newer and supports a forward-only rolling window of up to the 3 most recent biannual stable Nextflow families (`YY.04` / `YY.10`; `edge` releases are not a target). The plugin compiles once against the floor `.0` release (`26.04.0`) and runs its full dual-mode suite against `26.04.0`, `26.04.9`, and `26.10.9`. If an upstream change prevents a safe conservative bridge across all 3 families, `Plugin-Requires` bumps earlier in a minor or major release; older Nextflow pins remain served by prior releases in the Nextflow Plugin Registry.

## Safety model

nf-gc is intentionally conservative at boundaries it cannot prove. In particular:

- only successful, non-cached outputs owned by the task work directory are candidates;
- external/staged inputs are never acquired merely because they appear inside a task work directory;
- exact workflow outputs and published artifacts are retained per concrete Path when provenance is known;
- derived or unmatched workflow-output provenance falls back conservatively for the run;
- `topic:` demand is not mistaken for a terminal DAG leaf;
- ancestor/descendant outputs, directory-contained symlinks, and filesystem aliases that are not independent deletion units are retained conservatively;
- deletion never follows symbolic links;
- before reclaiming an output, nf-gc removes that task's `.exitcode` marker so a later `-resume` recomputes the task instead of reusing incomplete outputs.

Ownership or retention uncertainty means KEEP. Liveness uncertainty means WAIT at a coarser safe boundary.

## Validation

The repository has deterministic semantic tests for both clocks, dual-mode regression tests (`artifact` and `process`) for ownership/publication/filesystem/trace safety, and a pinned `nf-core/rnaseq 3.26.0` acceptance workload, run against Nextflow `26.04.9` and `26.10.9` on release tags and manual workflow dispatch. The acceptance matrix runs `process + link`, `artifact + link`, and `artifact + copy`, requires the same eventual reclaim set across policies, and verifies that artifact mode retains a real mid-run timing advantage without damaging published results.

For repository development:

```bash
./scripts/bootstrap-dev.sh
source scripts/env.sh
./scripts/test.sh
```

See [tests/testing.md](tests/testing.md) for the behavioral contract and test suite layout.

## Contributing

- [Contribution guide](CONTRIBUTING.md)
- [Reporting issues](docs/issues.md)
- [Testing](tests/testing.md)
- [Changelog](CHANGELOG.md)

## License

Licensed under the Apache License 2.0. See [LICENSE](LICENSE) for the full license text.
