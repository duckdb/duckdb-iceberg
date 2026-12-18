#!/usr/bin/env bash
set -euo pipefail

# Run the catalog-backed SQL suite. Callers can pass additional unittest filters.
unittest=$1
shift
tests=("$PWD/test/sql/local/catalog_test_config_setup/*" "$@")
config=$(scripts/catalog_test_config.sh)
"$unittest" --order lex "${tests[@]}" --list-test-names-only || true
"$unittest" --order lex "${tests[@]}" --test-config "$config"
