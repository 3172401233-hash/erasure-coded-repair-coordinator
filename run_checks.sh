#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

PYTHON_BIN="${PYTHON:-python3}"

echo "== compileall =="
"$PYTHON_BIN" -m compileall -q erasure_repair_coordinator tests

echo "== unittest =="
"$PYTHON_BIN" -m unittest discover -s tests -p 'test_*.py' -v

echo "== deterministic incident demo =="
"$PYTHON_BIN" -m erasure_repair_coordinator demo >/dev/null

echo "== write incident report =="
"$PYTHON_BIN" -m erasure_repair_coordinator report

echo "== checks passed =="
