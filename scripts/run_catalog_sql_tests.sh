#!/usr/bin/env bash
set -euo pipefail

# Run the catalog-backed SQL suite. Callers can pass name patterns to exclude, e.g. "*.test_slow".
unittest=$1
shift
tests="test/sql/local/catalog_test_config_setup/*"
if [ $# -gt 0 ]; then
	tests="\"$tests\""
	for exclude in "$@"; do
		tests+="~\"$exclude\""
	done
fi
config=$(scripts/catalog_test_config.sh)
"$unittest" "$tests" --list-tests
"$unittest" "$tests" --test-config "$config"
