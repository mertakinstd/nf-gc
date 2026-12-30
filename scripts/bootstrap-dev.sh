#!/usr/bin/env bash
# Copyright 2026 Mert Akin
# SPDX-License-Identifier: Apache-2.0

# Usage: ./scripts/bootstrap-dev.sh [nextflow-version ...]
# With no arguments, every supported Nextflow runtime is installed.

set -euo pipefail

readonly JAVA_VERSION="21.0.12+8"
readonly JAVA_FILE_VERSION="21.0.12_8"
readonly NF_TEST_VERSION="0.9.5"

readonly NEXTFLOW_VERSIONS=(26.04.0 26.04.9 26.10.9)
readonly NF_TEST_SHA256="b7679eb90cdc9642bfa89e9634db02ce6e699de53ad35ef0e2f4847634fc1641"

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TOOLS_DIR="$ROOT/.tools"
JAVA_HOME_LOCAL="$TOOLS_DIR/java"
NF_TEST_BIN="$TOOLS_DIR/nf-test"
NF_TEST_JAR="$TOOLS_DIR/nf-test.jar"

CLEANUP_PATHS=()

cleanup() {
    local path
    for path in "${CLEANUP_PATHS[@]}"; do
        [[ -n "$path" ]] && rm -rf "$path"
    done
}
trap cleanup EXIT

register_cleanup() {
    CLEANUP_PATHS+=("$1")
}

log() {
    printf '[nf-gc bootstrap] %s\n' "$*"
}

die() {
    printf '[nf-gc bootstrap] ERROR: %s\n' "$*" >&2
    exit 1
}

need_command() {
    command -v "$1" >/dev/null 2>&1 || die "Required command not found: $1"
}

download() {
    local url="$1"
    local dest="$2"

    if command -v curl >/dev/null 2>&1; then
        curl --fail --location --silent --show-error --retry 3 --output "$dest" "$url"
    elif command -v wget >/dev/null 2>&1; then
        wget --quiet --tries=3 --output-document="$dest" "$url"
    else
        die "curl or wget is required to download the development toolchain"
    fi
}

sha256_of() {
    local file="$1"
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$file" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$file" | awk '{print $1}'
    else
        die "sha256sum or shasum is required for checksum verification"
    fi
}

verify_sha256() {
    local file="$1"
    local expected="$2"
    local actual
    actual="$(sha256_of "$file")"
    [[ "$actual" == "$expected" ]] || die "Checksum mismatch for ${file##*/}: expected $expected, got $actual"
}

nextflow_sha256() {
    case "$1" in
        26.04.0) printf '%s\n' "5e2b4a354b4d7634d7211b71417d61606878fb49e9b224b50ded6e2c69114870" ;;
        26.04.9) printf '%s\n' "240befc5fc206b76bdbed75fb3f34ca43ad822e7dfd1649474491cdc54e107be" ;;
        26.10.9) printf '%s\n' "cc24eb05d78e9b52c5f786bc679e5d786c78fc2ef27b3cececf64032c5404a1d" ;;
        *) die "Unsupported Nextflow version: $1 (supported: ${NEXTFLOW_VERSIONS[*]})" ;;
    esac
}

temurin_sha256() {
    case "$1/$2" in
        linux/x64)     printf '%s\n' "e4446ff06a276155697597cc0f1b15da004ff083f4964a35271ecee567177370" ;;
        linux/aarch64) printf '%s\n' "eba38e871b02d407897bfe017ea35352dfc1420ef6d2112425b0c67325ca509d" ;;
        mac/x64)       printf '%s\n' "6b85c260eea574a995eacd0b3ee23c8042aa93b23a08e6478edafca0a0333d7f" ;;
        mac/aarch64)   printf '%s\n' "021d629349ebc12a409faa517b837ec80ceee8f58a5ac85c788ecad07ca6881c" ;;
        *) die "Unsupported Temurin JDK platform: $1/$2" ;;
    esac
}

platform_tuple() {
    local os arch java_os java_arch
    os="$(uname -s)"
    arch="$(uname -m)"

    case "$os" in
        Linux)  java_os="linux" ;;
        Darwin) java_os="mac" ;;
        *) die "Unsupported operating system: $os (supported: Linux, macOS)" ;;
    esac

    case "$arch" in
        x86_64|amd64) java_arch="x64" ;;
        arm64|aarch64) java_arch="aarch64" ;;
        *) die "Unsupported architecture: $arch (supported: x86_64, arm64/aarch64)" ;;
    esac

    printf '%s %s\n' "$java_os" "$java_arch"
}

install_java() {
    local java_os="$1"
    local java_arch="$2"
    local marker="$JAVA_HOME_LOCAL/.nf-gc-version"

    if [[ -x "$JAVA_HOME_LOCAL/bin/java" && -f "$marker" && "$(cat "$marker")" == "$JAVA_VERSION" ]]; then
        log "Temurin JDK $JAVA_VERSION already installed"
        return
    fi

    local filename url tmp archive extracted java_bin extracted_home expected
    expected="$(temurin_sha256 "$java_os" "$java_arch")"
    filename="OpenJDK21U-jdk_${java_arch}_${java_os}_hotspot_${JAVA_FILE_VERSION}.tar.gz"
    url="https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.12%2B8/$filename"
    tmp="$(mktemp -d "${TMPDIR:-/tmp}/nf-gc-java.XXXXXX")"
    archive="$tmp/$filename"
    extracted="$tmp/extracted"
    mkdir -p "$extracted"

    register_cleanup "$tmp"

    log "Downloading Temurin JDK $JAVA_VERSION ($java_os/$java_arch)"
    download "$url" "$archive"
    verify_sha256 "$archive" "$expected"

    tar -xzf "$archive" -C "$extracted"
    java_bin="$(find "$extracted" -type f -path '*/bin/java' -print -quit)"
    [[ -n "$java_bin" ]] || die "Could not locate bin/java in the Temurin archive"
    extracted_home="$(cd -- "$(dirname -- "$java_bin")/.." && pwd)"

    rm -rf "$JAVA_HOME_LOCAL"
    mkdir -p "$JAVA_HOME_LOCAL"
    cp -R "$extracted_home"/. "$JAVA_HOME_LOCAL"/
    printf '%s\n' "$JAVA_VERSION" > "$marker"

    rm -rf "$tmp"
}

install_nextflow() {
    local version="$1"
    local expected bin tmp url
    expected="$(nextflow_sha256 "$version")"
    bin="$TOOLS_DIR/nextflow-$version/nextflow"

    if [[ -f "$bin" && "$(sha256_of "$bin")" == "$expected" ]]; then
        log "Nextflow $version already installed"
        return
    fi

    tmp="$(mktemp "${TMPDIR:-/tmp}/nf-gc-nextflow.XXXXXX")"
    register_cleanup "$tmp"
    url="https://github.com/nextflow-io/nextflow/releases/download/v${version}/nextflow-${version}-dist"

    log "Downloading Nextflow $version"
    download "$url" "$tmp"
    verify_sha256 "$tmp" "$expected"
    mkdir -p "$TOOLS_DIR/nextflow-$version"
    install -m 0755 "$tmp" "$bin"

    rm -f "$tmp"
}

install_nf_test() {
    local marker="$TOOLS_DIR/.nf-test-version"
    if [[ -x "$NF_TEST_BIN" && -f "$NF_TEST_JAR" && -f "$marker" && "$(cat "$marker")" == "$NF_TEST_VERSION" ]]; then
        log "nf-test $NF_TEST_VERSION already installed"
        return
    fi

    local tmp archive url
    tmp="$(mktemp -d "${TMPDIR:-/tmp}/nf-gc-nf-test.XXXXXX")"
    archive="$tmp/nf-test-${NF_TEST_VERSION}.tar.gz"
    url="https://github.com/askimed/nf-test/releases/download/v${NF_TEST_VERSION}/nf-test-${NF_TEST_VERSION}.tar.gz"
    register_cleanup "$tmp"

    log "Downloading nf-test $NF_TEST_VERSION"
    download "$url" "$archive"
    verify_sha256 "$archive" "$NF_TEST_SHA256"
    tar -xzf "$archive" -C "$tmp" nf-test.jar
    install -m 0644 "$tmp/nf-test.jar" "$NF_TEST_JAR"

    cat > "$NF_TEST_BIN" <<'WRAPPER'
#!/usr/bin/env bash
set -euo pipefail
TOOLS_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
exec "$TOOLS_DIR/java/bin/java" -jar "$TOOLS_DIR/nf-test.jar" "$@"
WRAPPER
    chmod 0755 "$NF_TEST_BIN"
    printf '%s\n' "$NF_TEST_VERSION" > "$marker"

    rm -rf "$tmp"
}

verify_installation() {
    local java_version nextflow_version nf_test_version version

    java_version="$($JAVA_HOME_LOCAL/bin/java -version 2>&1 | head -n 1)"
    [[ "$java_version" == *"21.0.12"* ]] || die "Unexpected Java version: $java_version"

    for version in "$@"; do
        nextflow_version="$(JAVA_HOME="$JAVA_HOME_LOCAL" PATH="$JAVA_HOME_LOCAL/bin:$PATH" NXF_HOME="$ROOT/.nxf" NXF_VER="$version" "$TOOLS_DIR/nextflow-$version/nextflow" -version 2>&1)"
        [[ "$nextflow_version" == *"version $version"* ]] || die "Unexpected Nextflow $version version output"
        log "Nextflow $version verified"
    done

    nf_test_version="$($NF_TEST_BIN version 2>&1)"
    [[ "$nf_test_version" == *"$NF_TEST_VERSION"* ]] || die "Unexpected nf-test version output: $nf_test_version"

    log "$java_version"
    log "nf-test $NF_TEST_VERSION verified"
}

main() {
    local versions=("$@") version
    if [[ ${#versions[@]} -eq 0 ]]; then
        versions=("${NEXTFLOW_VERSIONS[@]}")
    fi
    for version in "${versions[@]}"; do
        nextflow_sha256 "$version" >/dev/null
    done

    need_command uname
    need_command tar
    need_command awk
    need_command find
    need_command install
    need_command tr

    mkdir -p "$TOOLS_DIR" "$ROOT/.nxf"

    local tuple java_os java_arch
    tuple="$(platform_tuple)"
    read -r java_os java_arch <<< "$tuple"

    install_java "$java_os" "$java_arch"
    for version in "${versions[@]}"; do
        install_nextflow "$version"
    done
    install_nf_test
    verify_installation "${versions[@]}"

    if command -v docker >/dev/null 2>&1; then
        log "Docker detected: $(docker --version 2>/dev/null || printf 'version unavailable')"
    else
        log "Docker not found (optional; not required for core nf-gc development)"
    fi

    log "Development environment is ready. Run: source scripts/env.sh"
}

main "$@"
