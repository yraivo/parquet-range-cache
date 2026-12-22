#!/usr/bin/env bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive PYTHONUNBUFFERED=1
export ARROW_DEFAULT_MEMORY_POOL=system
ulimit -n 65536
test "$(ulimit -n)" -ge 65536

if [[ $# -lt 2 || $# -gt 3 ]]; then
  echo "usage: bash scripts/run_m4_linux.sh <asan-ubsan|tsan> <wheel-root> [googletest-source]"
  exit 2
fi
mode=$1
wheel=$2
build="build/linux-$mode"
case "$mode" in
  asan-ubsan)
    sanitizer=address,undefined
    export ASAN_OPTIONS=detect_leaks=1:halt_on_error=1
    export UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1
    ;;
  tsan)
    sanitizer=thread
    export TSAN_OPTIONS=halt_on_error=1
    ;;
  *) exit 2 ;;
esac

run() {
  local limit=$1
  shift
  printf '[run] %s\n' "$*"
  timeout --kill-after=10s "$limit" stdbuf -oL -eL "$@"
}

flags="-fsanitize=$sanitizer -fno-omit-frame-pointer -g -O1 -Wall -Wextra"
if [[ -n ${PRC_CLANG_RESOURCE_DIR:-} ]]; then
  flags+=" -resource-dir=$PRC_CLANG_RESOURCE_DIR"
fi
if symbolizer=$(command -v llvm-symbolizer); then
  export ASAN_SYMBOLIZER_PATH=$symbolizer
fi
args=()
if [[ $# == 3 ]]; then
  args+=("-DFETCHCONTENT_SOURCE_DIR_GOOGLETEST=$3")
fi

echo "[toolchain] nofile=$(ulimit -n) sanitizer=$sanitizer memory_pool=$ARROW_DEFAULT_MEMORY_POOL"
run 15s clang++ --version
run 15s cmake --version
run 120s cmake -S . -B "$build" -G Ninja -DCMAKE_CXX_COMPILER=clang++ \
  -DCMAKE_EXPORT_COMPILE_COMMANDS=ON "-DPYARROW_UNPACK_DIR=$wheel" \
  "-DCMAKE_CXX_FLAGS=$flags" "${args[@]}"
run 600s cmake --build "$build" --parallel "${PRC_M4_JOBS:-4}"

python3 - "$build/compile_commands.json" "$sanitizer" <<'PY'
import json
import sys
from pathlib import Path

entries = json.loads(Path(sys.argv[1]).read_text())
flag = "-fsanitize=" + sys.argv[2]
for entry in entries:
    if flag not in entry["command"]:
        raise SystemExit("Missing sanitizer on " + Path(entry["file"]).name)
names = {Path(entry["file"]).name for entry in entries}
required = {"versioned_block_cache.cpp", "simulated_file.cpp", "cache_test_support.cpp",
            "caching_file_system.cpp", "gcs_versioned_handle.cpp", "m2_cache_test.cpp",
            "m2_cache_test_main.cpp", "m4_cache_test.cpp", "m4_gcs_race_verify.cpp",
            "gtest-all.cc", "gtest_main.cc"}
if not required <= names:
    raise SystemExit("Missing compilation entries: " + str(required - names))
print(f"[instrumentation] {len(entries)} compilation commands use {flag}")
print("[instrumentation] core, M2/M4 tests, GCS verifier and source-built GoogleTest checked")
PY

for family in arrow parquet; do
  for library in "$wheel"/pyarrow/lib"$family".so*; do
    if nm -D "$library" | grep -E '__asan_init|__ubsan_handle_|__tsan_init' >/dev/null; then
      echo "[instrumentation] unexpected sanitizer symbols in $(basename "$library")"
      exit 1
    fi
    echo "[instrumentation] $(basename "$library") has no sanitizer runtime symbols"
  done
done

run 300s ctest --test-dir "$build" --output-on-failure -V
