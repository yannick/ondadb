#!/usr/bin/env bash
# The CI-equivalent gate from AGENTS.md: clippy in all three feature
# configurations, the S3 build, and the test suite in all three. Logs to $1
# (default target/gate.log).
#
# GATE_ONLY names the steps to run, space separated (default: all of them):
# lint-safe lint-fast lint-nodefault build-s3 test-safe test-fast test-nodefault.
# CI uses it to spread the gate over parallel jobs under the same pass rule.
#
# A step passes only if its exit status is 0 AND, for `cargo test`, every test
# binary it ran printed `test result: ok`. Checking for the absence of FAILED,
# or piping through tail, has hidden a failing binary before (AGENTS.md).
# Tests run with --no-fail-fast, so one run names every failing binary.
set -uo pipefail
cd "$(dirname "$0")/.."
log=${1:-target/gate.log}
mkdir -p "$(dirname "$log")"
: >"$log"
fail=0

steps="lint-safe lint-fast lint-nodefault build-s3 test-safe test-fast test-nodefault"
only=${GATE_ONLY:-$steps}
for s in $only; do
    if [[ " $steps " != *" $s "* ]]; then
        echo "GATE_ONLY: unknown step '$s' (known: $steps)" >&2
        exit 2
    fi
done
want() { [[ " $only " == *" $1 "* ]]; }

step() {
    local out rc
    out=$(mktemp)
    echo "== $*" | tee -a "$log"
    "$@" >"$out" 2>&1
    rc=$?
    cat "$out" >>"$log"
    if [[ $rc -eq 0 && "$1 $2" == "cargo test" ]]; then
        local ran ok
        ran=$(grep -cE '^ +(Running|Doc-tests) ' "$out" || true)
        ok=$(grep -c 'test result: ok' "$out" || true)
        if [[ "$ran" -ne "$ok" ]]; then
            echo "   $ran test binaries ran but $ok reported 'test result: ok'" | tee -a "$log"
            rc=1
        fi
    fi
    rm -f "$out"
    echo "== rc=$rc $*" | tee -a "$log"
    [[ $rc -ne 0 ]] && fail=1
    return 0
}

want lint-safe && step cargo clippy --all-targets -- -D warnings
want lint-fast && step cargo clippy --all-targets --features unsafe-fastpath -- -D warnings
want lint-nodefault && step cargo clippy --all-targets --no-default-features -- -D warnings
want build-s3 && step cargo build --features s3
want test-safe && step cargo test --no-fail-fast
want test-fast && step cargo test --no-fail-fast --features unsafe-fastpath
want test-nodefault && step cargo test --no-fail-fast --no-default-features

echo "GATE fail=$fail (log: $log)"
exit $fail
