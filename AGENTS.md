# AGENTS.md

Guidance for coding agents working in this repository.

## Scope and repository layout

This file applies to the repository root. `duckdb/` is an upstream submodule with its own `duckdb/AGENTS.md`; follow that file for work inside the submodule.

- [src/STRUCTURE.md](src/STRUCTURE.md) maps the C++ implementation and public headers. Before adding or moving code, follow its links to the guide for the owning directory. Update the relevant guides and parent links when a responsibility or directory changes.
- `test/sql/`: sqllogictests. REST-catalog coverage is under `test/sql/local/catalog_test_config_setup/`.
- `test/python/`: PySpark, PyIceberg, and stdin-driven DuckDB integration tests.
- `test/configs/`: unittest initialization and compatibility configs for the supported REST catalogs.
- `scripts/data_generators/`: pytest-driven Iceberg data generator and catalog connection profiles.
- `make/catalogs/`: local catalog lifecycle and data-generation targets.
- `extension_config.cmake`: DuckDB extensions included in the build.
- `CMakeLists.txt`: top-level extension dependencies and linking; per-directory `src/**/CMakeLists.txt` list the C++ sources for each directory (mirroring the DuckDB submodule layout).
- `duckdb/` and `extension-ci-tools/`: git submodules. Do not edit or update them unless the task explicitly requires it.

Keep existing user changes intact. Runtime directories such as `.catalogs/`, `.venv-spark4/`, `build/`, `data/generated/`, `.cache/`, and test temp directories are generated or ignored and should not be committed.

## Branches and pull requests

`v2.0-cyanoptera` is the default branch and the default merge target. It tracks the v2.0.x bug-fix releases. `main` tracks the unreleased v2.1 release.

- Open PRs against `v2.0-cyanoptera` unless told otherwise: bug fixes, test fixes, CI, docs, and anything that should ship in a v2.0.x release. Maintainers carry these changes forward to `main`.
- Target `main` only for new features or breaking changes that must not ship in v2.0.x, or when the user explicitly asks for it, or when the PR relies on duckdb core functionality that is not available in v2.0-cyanoptera
- If unsure, target `v2.0-cyanoptera` and say so in the PR description.

Create the working branch from the branch you are targeting. A PR built on `main` but opened against `v2.0-cyanoptera` pulls in unreleased v2.1 commits. Pass the base explicitly, because forks and older clones may still treat `main` as the default. In the commands below, `upstream` is whichever remote points at `duckdb/duckdb-iceberg` (often `origin` in a direct clone):

```shell
git fetch upstream
git switch -c my-fix upstream/v2.0-cyanoptera
gh pr create --repo duckdb/duckdb-iceberg --base v2.0-cyanoptera
```

## Sources of truth

Read these before changing build or catalog behavior:

- The root `Makefile` defines extension settings and includes the catalog fragments.
- `extension-ci-tools/makefiles/duckdb_extension.Makefile` defines the standard build, test, format, clean, and update targets.
- `make/util.mk` owns `.catalogs/.active_catalog` and catalog switching.
- `make/catalogs/*.mk` owns service lifecycle and data generation.
- `scripts/data_generators/integration_config.py` owns REST catalog profiles, Spark runtimes, endpoints, and capabilities used by Python tests.
- `test/configs/*.json` owns unittest initialization SQL and catalog-specific skip policy.
- `.github/workflows/test-*-catalog.yml` shows the CI command sequence for each catalog.

Do not duplicate catalog credentials, endpoints, capabilities, or skip policy in a new location unless the task requires a new source of truth.

## Build and formatting

The build uses vcpkg. Set `VCPKG_TOOLCHAIN_PATH` to the vcpkg CMake toolchain unless the environment already provides it.

```shell
make debug
make release
make reldebug
make relassert
```

Build outputs live under `build/<configuration>/`. Standard test targets do not declare the corresponding build as a prerequisite, so build first.

```shell
make release && make test
make debug && make test_debug
make reldebug && make test_reldebug
```

Run formatting through the delegated targets:

```shell
make format-check
make format-fix
```

When adding a C++ implementation file, add it to the `OBJECT` library in the `CMakeLists.txt` of the directory the file lives in (each source directory has its own `CMakeLists.txt`, mirroring the DuckDB submodule layout). If you add a new directory, give it a `CMakeLists.txt` that appends its objects to `ALL_OBJECT_FILES` and `add_subdirectory()` it from its parent. Follow existing DuckDB C++ conventions and prefer the narrowest relevant build before a full rebuild.

## Testing expectations

Use the smallest relevant test while iterating, then broaden validation in proportion to the change.

Assume tests must run serially unless their isolation has been verified. Do not launch multiple unittest processes, pytest workers, CI shards, or agent-driven test commands in parallel merely to reduce runtime. Before introducing parallelism, inspect setup and cleanup and confirm that the tests do not share or mutate the same catalog, warehouse, namespace, table names, generated files, temporary paths, ports, or services. If isolation is uncertain, run the tests sequentially.

```shell
# A normal extension test
./build/debug/test/unittest test/sql/local/iceberg_scans/iceberg_scan.test

# A catalog-backed test
./build/debug/test/unittest \
  --test-config "$(scripts/catalog_test_config.sh)" \
  test/sql/local/catalog_test_config_setup/catalog_agnostic/create/test_create_table.test

# Python integration tests
python3 -m pytest -vv test/python \
  --unittest-binary ./build/debug/test/unittest \
  --test-python-verbosity verbose
```

Sqllogictests use `.test`; expensive tests use `.test_slow`. Put behavior shared by all REST catalogs under `catalog_agnostic/` and catalog-only behavior under the existing `catalog_specifc/<catalog>/` tree. The directory name `catalog_specifc` is intentionally reproduced here because that is its current spelling; do not silently rename the tree.

When inspecting REST-catalog table metadata directly (JSON metadata files, Avro manifest lists, or Avro manifests), wrap the catalog lookup that obtains the metadata paths and all subsequent file reads in the same explicit `BEGIN` / `COMMIT` transaction on the same connection. Start the transaction before calling functions such as `iceberg_metadata` or `iceberg_snapshots`, and commit after the `read_json`, `read_avro`, or `avro_metadata` assertions. Catalog-vended storage credentials are scoped to the transaction; saving a path in a variable does not retain its credentials after that transaction ends. Without this scope, catalogs such as Polaris can return HTTP 403 for direct metadata reads even when normal table queries succeed.

Python tests outside `test/python/cloud/` require an active REST catalog. Cloud tests are only collected when requested explicitly. Use the existing `requires_spark`, `requires_capabilities`, and `spark_seed_tables` markers rather than open-coding environment checks.

## Catalog workflow and invariants

Supported REST catalog markers are `fixture`, `lakekeeper`, `nessie`, and `polaris`; `local` is valid for data generation but not for REST-catalog unittest config resolution.

The test-only `mock` marker is also supported for SQL tests. `make mock` / `make mock-stop` manage a Python standard-library server without Docker, using the endpoint and skip policy in `test/configs/mock.json` and fresh run directories under `.catalogs/mock/`. CI runs the catalog-agnostic SQL suite excluding `.test_slow`; the mock has no Spark generator or Python integration profile. See `scripts/mock_rest_catalog/README.md`.

The `sql` marker selects `test/configs/sql.json`: an Iceberg SQL catalog (`CATALOG_TYPE 'sql'`, alias `'jdbc'`) stored in a DuckDB database file under each test's temporary directory, with DuckDB writing the table metadata files itself (see `src/catalog/metastore/`). It needs no service or network. `make test_sql_catalog_<config>` runs `catalog_specifc/sql/` and the catalog-agnostic suite excluding `.test_slow`; it does not change `.catalogs/.active_catalog`. Only DuckDB database files (`URI 'duckdb:<path>'`) can hold the catalog for now.

`make test_mock_native_reldebug` runs the same supported catalog suite using an in-process C++ HTTP provider, without services or networking. `test/configs/mock_native.json` inherits the Python mock's capabilities and skips. Native targets do not change `.catalogs/.active_catalog`. Run `build/reldebug/test/unittest_iceberg_native` for database-lifetime and publication-failure API tests. See `test/native_catalog/README.md`. `make test_mock_native_verify_commit_<config>` runs the catalog-agnostic suite with `iceberg_verify_client_commit`, which also applies every REST commit client-side and compares the result with the catalog's.

```shell
make fixture-data
make lakekeeper-data
make nessie-data
make polaris-data
```

Pass `TEST=<pytest -k expression>` to a `*-data` target to generate a subset. These targets create `.venv-spark4`, install `scripts/requirements.txt`, and invoke `scripts/data_generators/test_generate_data.py`.

Important lifecycle details:

- A start target stops the catalog recorded in `.catalogs/.active_catalog`, starts the requested service, and updates the marker.
- Execute `scripts/catalog_test_config.sh` directly to resolve the active config; its shebang selects Bash even from zsh.
- All four local catalog targets require Docker Compose. Lakekeeper and Gravitino may use `sudo` to add `127.0.0.1 seaweedfs` to `/etc/hosts`.
- Lakekeeper, Nessie, and Polaris use pinned checkouts under `~/.duckdb-iceberg/catalogs/` (`CATALOG_REPOS_DIR`). Worktrees share checkouts by revision and, for Lakekeeper and Nessie, Compose patch. Preserve the pins and patches unless the task calls for a change.
- Catalog start and data targets mutate local services and generated data. Do not run them merely to validate documentation or inspect Make behavior.

## Test configs

`test/configs/{fixture,lakekeeper,nessie,polaris}.json` are the active REST-catalog configs. Each config has three core responsibilities:

1. `on_init` creates secrets, attaches the catalog as `my_datalake`, and performs any required schema setup.
2. `statically_loaded_extensions` ensures the unittest process has the required extensions.
3. `test_env` sets `CATALOG_TEST_CONFIG_SETUP` so sqllogictests select the right catalog behavior.

Lakekeeper, Nessie, and Polaris also define grouped `skip_tests` entries with reasons. When a failure is catalog-specific, add the narrowest affected path to the matching config and give a concrete reason. Do not weaken a catalog-agnostic assertion to hide one catalog's limitation. Remove skips when support is added.

`fixture_duckdb_tests.json` is a separate config for running portions of DuckDB's upstream suite against the fixture catalog. It creates a schema per base test and contains a much broader skip policy. Do not confuse it with `fixture.json`, which is used by this extension's catalog-backed suite.

After editing configs, at minimum validate their syntax:

```shell
jq empty test/configs/*.json
```

Keep `scripts/data_generators/integration_config.py`, the matching `make/catalogs/*.mk`, and the unittest config aligned when endpoints, credentials, warehouse names, or capability support changes.

## Change checklist

- Build-system change: inspect both the root Makefile and the delegated extension Makefile; use `make -n` or `make -pn` only when it cannot start services or delete data.
- C++ change: run `make format-check`, build the relevant configuration, and run focused sqllogictests.
- Catalog behavior change: start/generate only the affected catalog, run its focused config-backed test, then run the relevant catalog test directory when practical.
- Generator change: run the specific case with `TEST=<case> make <catalog>-data`; preserve registered skip/xfail semantics.
- Config-only change: parse all JSON configs and run at least one test that resolves the active config if services are already available.
- Documentation-only change: verify commands statically and do not start containers, clone catalog repositories, install dependencies, or remove generated data.
