#!/usr/bin/env bash
# Start an empty emulator, run lab.py, save the output and stop the emulator. Usage: run.sh RUN_NAME COMMAND
set -uo pipefail
cd "$(dirname "$0")"
out="$PWD/results/raw/${1:?run name}"; shift; [ -e "$out" ] && { echo "$out exists"; exit 2; }
source "${EMULATOR_ENV:?}"
ss -ltn | grep -q "127.0.0.1:$EMU_PORT " && { echo "port in use"; exit 2; }
mkdir -p "$out"; sha256sum lab.py run.sh >"$out/code-hashes.txt"
HOME="$EMU_HOME" EMULATOR_TELEMETRY=off "$EMU_BIN" >"$out/emulator.log" 2>&1 & pid=$!
trap 'kill $pid 2>/dev/null; wait $pid 2>/dev/null' EXIT
for _ in $(seq 60); do [ -f "$EMU_FILES/ca.pem" ] && curl -sf --cacert "$EMU_FILES/ca.pem" "$AWS_ENDPOINT_URL/__admin/health" >/dev/null && break; sleep 1; done
export AWS_CA_BUNDLE="$EMU_FILES/ca.pem" PYTHONDONTWRITEBYTECODE=1
.venv/bin/python lab.py "$@" 2>&1 | sed -u 's/000000000000/ACCOUNT/g' | tee "$out/output.txt"
code=${PIPESTATUS[0]}; echo "exit=$code" >"$out/exit-code.txt"; exit "$code"
