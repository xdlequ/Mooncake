#!/usr/bin/env bash
# Copyright 2026 KVCache.AI
# SPDX-License-Identifier: Apache-2.0
# Run from the repository root with an existing configured Linux UB build.
set -uo pipefail
build=${1:?Usage: bash scripts/ci/verify_ub_pool_review.sh BUILD_DIR [OUTPUT_DIR]}
out=${2:-ub-pool-verification-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$out"
out=$(cd "$out" && pwd)
if [[ ! -f "$build/CMakeCache.txt" ]]; then
    echo "Missing $build/CMakeCache.txt; pass the configured Linux UB build." >&2
    exit 2
fi
{
    date -Is
    uname -a
    git rev-parse HEAD
    git status --short --ignore-submodules
    cmake --version
    ctest --version
    c++ --version
    lscpu
    grep -E '^(USE_UB|USE_UB_MOCK|USE_TENT|BUILD_UNIT_TESTS|TENT_UB_REAL_DEVICE_TESTS|CMAKE_BUILD_TYPE|CMAKE_CXX_COMPILER|CMAKE_CXX_FLAGS|URMA_)[^=]*=' "$build/CMakeCache.txt"
    if command -v pkg-config >/dev/null; then pkg-config --modversion liburma; fi
    if command -v ldconfig >/dev/null; then ldconfig -p | grep -i urma; fi
} >"$out/environment.txt" 2>&1
git diff --binary HEAD >"$out/changes.patch"
ctest --test-dir "$build" -N -V >"$out/test-inventory.txt" 2>&1
cmake --build "$build" --parallel "${JOBS:-4}" >"$out/build.log" 2>&1
build_status=$?
test_status=125
repeat_status=125
if (( build_status == 0 )); then
    # CTest preserves the repository's per-test GTest filters.
    ctest --test-dir "$build" -R '^tent_ub_.*test$' \
        --output-on-failure --no-tests=error --timeout 120 >"$out/ctest.log" 2>&1
    test_status=$?
    cp "$build/Testing/Temporary/LastTest.log" "$out/first-LastTest.log" 2>/dev/null || true
    cp "$build/Testing/Temporary/LastTestsFailed.log" "$out/first-LastTestsFailed.log" 2>/dev/null || true
    ctest --test-dir "$build" \
        -R '^tent_ub_(pooled_core|pool_integration|drain_controller|completion_gate|probe_rebuild|probe_publication)_test$' \
        --repeat until-fail:20 --output-on-failure --no-tests=error --timeout 120 \
        >"$out/repeat.log" 2>&1
    repeat_status=$?
fi
for name in LastTest.log LastTestsFailed.log; do
    if [[ -f "$build/Testing/Temporary/$name" ]]; then
        cp "$build/Testing/Temporary/$name" "$out/$name"
    fi
done
printf 'build=%s\nctest=%s\nrepeat=%s\n' \
    "$build_status" "$test_status" "$repeat_status" >"$out/status.txt"
tar -czf "$out.tar.gz" -C "$(dirname "$out")" "$(basename "$out")"
echo "Results: $out.tar.gz"
(( build_status == 0 && test_status == 0 && repeat_status == 0 ))
