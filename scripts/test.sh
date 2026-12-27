#!/usr/bin/env bash
# Copyright 2026 Mert Akin
# SPDX-License-Identifier: Apache-2.0

# Usage: [NF_GC_TEST_SHARDS=4] ./scripts/test.sh [nextflow-version ...]
# Builds once, then runs nf-test on each given Nextflow runtime
# (default: the runtime selected by scripts/env.sh; NF_GC_TEST_SHARDS defaults
# to 1 for simple sequential execution).

set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

shards="${NF_GC_TEST_SHARDS:-1}"
if [[ ! "$shards" =~ ^[1-9][0-9]*$ ]]; then
    printf '[nf-gc test] ERROR: NF_GC_TEST_SHARDS must be a positive integer (got %s)\n' "$shards" >&2
    exit 1
fi

if [[ $# -gt 0 ]]; then
    export NF_GC_NEXTFLOW_VERSION="$1"
fi
source "$ROOT/scripts/env.sh"

./gradlew test assemble installPlugin

run_nf_test() {
    local version="$1"
    local pass="$2"
    shift 2

    if [[ "$shards" -eq 1 ]]; then
        nf-test test "$@" --verbose
        return
    fi

    local shard_root="$ROOT/.nf-test/shards/${version}-${pass}"
    rm -rf "$shard_root"
    mkdir -p "$shard_root"

    local pids=()
    local k
    for ((k = 1; k <= shards; k++)); do
        (
            export NF_GC_NFTEST_WORKDIR="$shard_root/$k"
            nf-test test "$@" \
                --shard "${k}/${shards}" \
                --log "$shard_root/shard-${k}.log" \
                --verbose
        ) > "$shard_root/shard-${k}.out" 2>&1 &
        pids+=("$!")
    done

    local failed=0
    for ((k = 1; k <= shards; k++)); do
        local pid="${pids[$((k - 1))]}"
        if wait "$pid"; then
            local summary
            summary="$(sed 's/\x1b\[[0-9;]*m//g' "$shard_root/shard-${k}.out" | grep -E '(SUCCESS|FAILURE): Executed' | tail -n 1 || true)"
            printf '[nf-gc test] shard %d/%d: %s\n' "$k" "$shards" "${summary:-PASSED}"
        else
            failed=1
            printf '[nf-gc test] shard %d/%d FAILED:\n' "$k" "$shards" >&2
            cat "$shard_root/shard-${k}.out" >&2
        fi
    done

    return "$failed"
}

versions=("${@:-$NF_GC_NEXTFLOW_VERSION}")

for version in "${versions[@]}"; do
    (
        export NF_GC_NEXTFLOW_VERSION="$version"
        source "$ROOT/scripts/env.sh"
        export NXF_OFFLINE=true
        export NXF_OPTS="${NXF_OPTS:+${NXF_OPTS} }-XX:TieredStopAtLevel=1 -XX:+UseSerialGC"

        printf '[nf-gc test] nf-test (default + semantic modes, shards=%d) on Nextflow %s\n' "$shards" "$version"
        run_nf_test "$version" default tests
        printf '[nf-gc test] nf-test (regression in process mode, shards=%d) on Nextflow %s\n' "$shards" "$version"
        run_nf_test "$version" process tests/regression --profile process
    )
done
