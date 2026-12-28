#!/usr/bin/env bash
# Copyright 2026 Mert Akin
# SPDX-License-Identifier: Apache-2.0

# Source this file after running ./scripts/bootstrap-dev.sh.
# Select the Nextflow runtime with NF_GC_NEXTFLOW_VERSION (default 26.10.9).

_NF_GC_ENV_SOURCE="${BASH_SOURCE[0]:-$0}"
NF_GC_ROOT="$(cd -- "$(dirname -- "$_NF_GC_ENV_SOURCE")/.." && pwd)"
unset _NF_GC_ENV_SOURCE
export NF_GC_ROOT

NF_GC_TOOLS="$NF_GC_ROOT/.tools"
NF_GC_JAVA_HOME="$NF_GC_TOOLS/java"
NF_GC_NEXTFLOW_VERSION="${NF_GC_NEXTFLOW_VERSION:-26.10.9}"
export NF_GC_NEXTFLOW_VERSION
NF_GC_NEXTFLOW_DIR="$NF_GC_TOOLS/nextflow-$NF_GC_NEXTFLOW_VERSION"

if [[ ! -x "$NF_GC_JAVA_HOME/bin/java" || ! -x "$NF_GC_TOOLS/nf-test" ]]; then
    printf '%s\n' \
        "nf-gc development tools are not installed." \
        "Run ./scripts/bootstrap-dev.sh before sourcing scripts/env.sh." >&2
    unset NF_GC_TOOLS NF_GC_JAVA_HOME NF_GC_NEXTFLOW_DIR
    return 1 2>/dev/null || exit 1
fi

if [[ ! -x "$NF_GC_NEXTFLOW_DIR/nextflow" ]]; then
    printf '%s\n' \
        "Nextflow $NF_GC_NEXTFLOW_VERSION is not installed." \
        "Run ./scripts/bootstrap-dev.sh $NF_GC_NEXTFLOW_VERSION before sourcing scripts/env.sh." >&2
    unset NF_GC_TOOLS NF_GC_JAVA_HOME NF_GC_NEXTFLOW_DIR
    return 1 2>/dev/null || exit 1
fi

export JAVA_HOME="$NF_GC_JAVA_HOME"
export NXF_VER="$NF_GC_NEXTFLOW_VERSION"
export NXF_HOME="$NF_GC_ROOT/.nxf"
export NXF_DISABLE_CHECK_LATEST=true

# Drop any runtime directory from an earlier source so the selection switches.
_nf_gc_path=""
_nf_gc_rest="$PATH"
while [[ -n "$_nf_gc_rest" ]]; do
    _nf_gc_entry="${_nf_gc_rest%%:*}"
    case "$_nf_gc_rest" in
        *:*) _nf_gc_rest="${_nf_gc_rest#*:}" ;;
        *) _nf_gc_rest="" ;;
    esac
    case "$_nf_gc_entry" in
        "$NF_GC_TOOLS"/nextflow-*) ;;
        *) _nf_gc_path="${_nf_gc_path:+$_nf_gc_path:}$_nf_gc_entry" ;;
    esac
done
PATH="$_nf_gc_path"
unset _nf_gc_path _nf_gc_rest _nf_gc_entry

case ":$PATH:" in
    *":$NF_GC_TOOLS:"*) ;;
    *) PATH="$NF_GC_TOOLS:$PATH" ;;
esac
case ":$PATH:" in
    *":$JAVA_HOME/bin:"*) ;;
    *) PATH="$JAVA_HOME/bin:$PATH" ;;
esac
PATH="$NF_GC_NEXTFLOW_DIR:$PATH"
export PATH

unset NF_GC_TOOLS NF_GC_JAVA_HOME NF_GC_NEXTFLOW_DIR
