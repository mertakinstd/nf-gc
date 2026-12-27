#!/usr/bin/env bash
# Copyright 2026 Mert Akin
# SPDX-License-Identifier: Apache-2.0

# Usage: ./scripts/test.sh [nextflow-version ...]
# Builds once, then runs nf-test on each given Nextflow runtime
# (default: the runtime selected by scripts/env.sh).

set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ $# -gt 0 ]]; then
    export NF_GC_NEXTFLOW_VERSION="$1"
fi
source "$ROOT/scripts/env.sh"

./gradlew clean test assemble installPlugin

versions=("${@:-$NF_GC_NEXTFLOW_VERSION}")

for version in "${versions[@]}"; do
    (
        export NF_GC_NEXTFLOW_VERSION="$version"
        source "$ROOT/scripts/env.sh"
        printf '[nf-gc test] nf-test (default + semantic modes) on Nextflow %s\n' "$version"
        nf-test test tests --verbose
        printf '[nf-gc test] nf-test (regression in process mode) on Nextflow %s\n' "$version"
        nf-test test tests/regression --profile process --verbose
    )
done
