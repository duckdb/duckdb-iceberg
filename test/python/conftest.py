import importlib
import importlib.util
import sys
import subprocess
from pathlib import Path
import pytest
from packaging.specifiers import SpecifierSet
from packaging.version import Version


REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.data_generators.integration_config import (
    REST_CATALOG_NAMES,
    get_rest_catalog_profile,
    resolve_active_catalog,
    resolve_pyspark_runtime,
)
from scripts.data_generators.tests import IcebergTest
from spark_seed import SparkSeedTable


if importlib.util.find_spec("pyspark") is not None:
    pyspark = importlib.import_module("pyspark")
    PYSPARK_VERSION = Version(pyspark.__version__)
else:
    pyspark = None
    PYSPARK_VERSION = None


TEST_PYTHON_VERBOSITY_LEVELS = ("normal", "verbose")


def is_active_catalog(catalog: str) -> bool:
    try:
        return (
            resolve_active_catalog(
                allowed_catalogs=REST_CATALOG_NAMES,
                purpose="catalog-backed test/python runs",
            )
            == catalog
        )
    except RuntimeError:
        return False


def _requires_catalog_options(path: str) -> bool:
    return "cloud" not in Path(path).parts


def _selected_catalog_profile(config: pytest.Config):
    try:
        catalog = resolve_active_catalog(
            allowed_catalogs=REST_CATALOG_NAMES,
            purpose="catalog-backed test/python runs",
        )
    except RuntimeError as exc:
        raise pytest.UsageError(str(exc)) from exc
    return get_rest_catalog_profile(catalog)


def _selected_spark_runtime(catalog: str):
    try:
        runtime, _ = resolve_pyspark_runtime(catalog=catalog, purpose="catalog-backed test/python runs")
    except RuntimeError as exc:
        raise pytest.UsageError(str(exc)) from exc
    return runtime


def _test_python_verbosity(config: pytest.Config) -> str:
    return config.getoption("--test-python-verbosity")


def _is_verbose_test_python_run(config: pytest.Config) -> bool:
    return _test_python_verbosity(config) == "verbose"


def _requirement_failure_message(requirement: str, catalog_profile, spark_runtime) -> list[str]:
    if requirement in ("format_v3", "format_v4"):
        version = requirement.removeprefix("format_v")
        failures = []
        if requirement not in spark_runtime.capabilities:
            failures.append(f"Spark runtime {spark_runtime.name} does not support Iceberg format version {version}")
        if requirement not in catalog_profile.capabilities:
            failures.append(
                f"Catalog '{catalog_profile.name}' does not support Iceberg format version {version} in this suite"
            )
        return failures
    if requirement == "row_lineage":
        if "row_lineage" not in catalog_profile.capabilities:
            return [f"Catalog '{catalog_profile.name}' does not support row-lineage coverage in this suite"]
        return []
    if requirement == "allows_cleanup":
        if "allows_cleanup" not in catalog_profile.capabilities:
            return [f"Catalog '{catalog_profile.name}' does not allow data cleanup"]
        return []
    if requirement == "snapshot_refs":
        if "snapshot_refs" not in catalog_profile.capabilities:
            return [f"Catalog '{catalog_profile.name}' does not support Iceberg table-level branches and tags"]
        return []
    raise pytest.UsageError(
        f"Unknown test/python capability requirement '{requirement}'. "
        "Supported requirements: format_v3, format_v4, row_lineage, allows_cleanup, snapshot_refs."
    )


def _collect_requirement_failures(item, catalog_profile, spark_runtime) -> list[str]:
    failures = []
    for marker in item.iter_markers(name="requires_capabilities"):
        for requirement in marker.args:
            if not isinstance(requirement, str):
                raise pytest.UsageError(
                    f"{item.nodeid} uses requires_capabilities with a non-string requirement: {requirement!r}"
                )
            failures.extend(_requirement_failure_message(requirement, catalog_profile, spark_runtime))
    return failures


def capability_param(value, *requirements: str, id: str | None = None):
    marks = ()
    if requirements:
        marks = (pytest.mark.requires_capabilities(*requirements),)
    return pytest.param(value, marks=marks, id=id)


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "duckdb_setup_tests(*paths): run sqllogictests relative to test/sql/local/catalog_test_config_setup "
        "before reading their tables with another engine; once=True reuses an immutable setup within this session",
    )
    config.addinivalue_line(
        "markers",
        "requires_spark(spec): require Spark version matching spec "
        "(PEP 440 specifier, e.g. '>=3.5,<4.0', '==4.0.*')",
    )
    config.addinivalue_line(
        "markers",
        "spark_seed_tables(*tables): seed catalog_connection with registered names or SparkSeedTable objects",
    )
    config.addinivalue_line(
        "markers",
        "requires_capabilities(*requirements): require named catalog/runtime capabilities before test setup "
        "(currently: 'format_v3', 'format_v4', 'row_lineage', 'allows_cleanup', 'snapshot_refs')",
    )


def pytest_addoption(parser):
    parser.addoption(
        "--unittest-binary",
        action="store",
        default=None,
        help="Provide the unittest binary to use for stdin-driven integration tests",
    )
    parser.addoption(
        "--print-unittest-stdin",
        action="store_true",
        default=False,
        help="Print the sqllogictest stdin transcript for stdin-driven integration tests",
    )
    parser.addoption(
        "--test-python-verbosity",
        action="store",
        choices=TEST_PYTHON_VERBOSITY_LEVELS,
        default="normal",
        help="Higher-level verbosity for test/python runs. 'verbose' prints selected environment and requirement skips.",
    )


def pytest_ignore_collect(collection_path, config):
    requested_paths = [Path(arg) for arg in config.args if not arg.startswith("-")]
    explicit_cloud_run = any("cloud" in path.parts for path in requested_paths)
    if not explicit_cloud_run and "cloud" in Path(str(collection_path)).parts:
        return True
    explicit_benchmark_run = any("benchmark" in path.parts for path in requested_paths)
    if not explicit_benchmark_run and "benchmark" in Path(str(collection_path)).parts:
        return True
    return False


@pytest.fixture()
def unittest_binary(request):
    custom_arg = request.config.getoption("--unittest-binary")
    if not custom_arg:
        raise ValueError(
            "Please provide a unittest binary path to the tester, using '--unittest-binary <path_to_unittest>'"
        )
    return custom_arg


@pytest.fixture()
def print_unittest_stdin(pytestconfig):
    return pytestconfig.getoption("--print-unittest-stdin")


@pytest.fixture(scope="session")
def catalog_profile(pytestconfig):
    profile = getattr(pytestconfig, "_catalog_profile", None)
    if profile is None:
        raise pytest.UsageError("Catalog profile is only available for catalog-backed test/python runs")
    return profile


@pytest.fixture(scope="session")
def spark_runtime(pytestconfig):
    runtime = getattr(pytestconfig, "_spark_runtime", None)
    if runtime is None:
        raise pytest.UsageError("Spark runtime is only available for catalog-backed test/python runs")
    return runtime


@pytest.fixture(scope="session")
def unittest_test_config(catalog_profile):
    return catalog_profile.unittest_config


@pytest.fixture(scope="session")
def duckdb_catalog_init_sql(catalog_profile):
    return catalog_profile.duckdb_catalog_init_sql


@pytest.fixture(scope="session")
def rest_catalog(catalog_profile):
    pyice_rest = pytest.importorskip("pyiceberg.catalog.rest")
    return pyice_rest.RestCatalog("rest", **catalog_profile.build_pyiceberg_config())


def _find_generator_case(table_name: str):
    matches = []
    for generator_class in IcebergTest.registry:
        # Read the directory-derived identity without running subclass setup:
        # some constructors open DuckDB connections and generate TPC-H data.
        generator = IcebergTest(sys.modules[generator_class.__module__].__file__)
        if generator.table == table_name or generator.qualified_name == table_name:
            matches.append((generator.qualified_name, generator_class))

    if not matches:
        raise ValueError(f"No data generator registered for table '{table_name}'")
    if len(matches) > 1:
        matched_names = ", ".join(name for name, _ in matches)
        raise ValueError(
            f"Multiple data generators match '{table_name}': {matched_names}. "
            "Use the fully qualified generator name instead."
        )
    return matches[0][1]()


def _resolve_seed_table(table):
    if isinstance(table, str):
        return _find_generator_case(table)
    if isinstance(table, SparkSeedTable):
        return table
    raise ValueError(
        "spark_seed_tables entries must be registered table names or SparkSeedTable objects, "
        f"got {type(table).__name__}"
    )


@pytest.fixture(scope="session")
def catalog_session_connection(catalog_profile, spark_runtime):
    from scripts.data_generators.connections import IcebergConnection

    connection = IcebergConnection.get_class(catalog_profile.connection_key)(runtime=spark_runtime)
    yield connection
    connection.close()


@pytest.fixture()
def catalog_connection(request, catalog_session_connection):
    connection = catalog_session_connection
    seed_marker = request.node.get_closest_marker("spark_seed_tables")
    seed_names = list(seed_marker.args) if seed_marker else []

    for table in seed_names:
        seed_table = _resolve_seed_table(table)
        if isinstance(seed_table, IcebergTest):
            seed_table.write_intermediates = False
        seed_table.generate(connection)

    yield connection


@pytest.fixture()
def spark_con(catalog_connection):
    return catalog_connection.con


@pytest.fixture(scope="session")
def completed_duckdb_setups():
    return set()


@pytest.fixture(autouse=True)
def duckdb_setup_tests(request, completed_duckdb_setups):
    marker = request.node.get_closest_marker("duckdb_setup_tests")
    if marker is None:
        return

    # A Spark -> DuckDB -> Spark roundtrip must seed its source before DuckDB
    # modifies it. Reuse the existing generator registry and capability checks.
    if request.node.get_closest_marker("spark_seed_tables") is not None:
        request.getfixturevalue("catalog_connection")

    binary = Path(request.getfixturevalue("unittest_binary")).resolve()
    test_config = request.getfixturevalue("unittest_test_config")
    for relative_path in marker.args:
        test_path = Path("test/sql/local/catalog_test_config_setup") / relative_path
        once = marker.kwargs.get("once", False)
        if once and test_path in completed_duckdb_setups:
            continue
        if not (REPO_ROOT / test_path).is_file():
            raise pytest.UsageError(f"Missing DuckDB setup test: {test_path}")
        result = subprocess.run(
            [str(binary), "--test-config", str(test_config), str(test_path)],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        output = result.stdout + result.stderr
        if result.returncode:
            pytest.fail(f"DuckDB setup failed: {test_path}\n{output}")
        if "ran tests: 0 passed, 1 skipped" in output:
            pytest.skip(f"DuckDB setup unavailable for this catalog/build: {test_path}\n{output}")
        if once:
            completed_duckdb_setups.add(test_path)


def pytest_report_header(config):
    if not _is_verbose_test_python_run(config):
        return None

    return [f"test/python verbosity: {_test_python_verbosity(config)}"]


def pytest_collection_modifyitems(config, items):
    needs_catalog_options = any(_requires_catalog_options(str(item.fspath)) for item in items)
    if needs_catalog_options:
        config._catalog_profile = _selected_catalog_profile(config)
        config._spark_runtime = _selected_spark_runtime(config._catalog_profile.name)
        config._requirement_skip_log = []

    for item in items:
        if needs_catalog_options and _requires_catalog_options(str(item.fspath)):
            failures = _collect_requirement_failures(item, config._catalog_profile, config._spark_runtime)
            if failures:
                skip_reason = "Test requirements not met: " + "; ".join(failures)
                item.add_marker(pytest.mark.skip(reason=skip_reason))
                config._requirement_skip_log.append((item.nodeid, failures))

        marker = item.get_closest_marker("requires_spark")
        if marker is None:
            continue

        spec = SpecifierSet(marker.args[0])
        if PYSPARK_VERSION is None:
            item.add_marker(pytest.mark.skip(reason=f"Requires Spark {spec}, but PySpark is not installed"))
        elif PYSPARK_VERSION not in spec:
            item.add_marker(
                pytest.mark.skip(reason=f"Requires Spark {spec}, but current PySpark version is {PYSPARK_VERSION}")
            )


def pytest_terminal_summary(terminalreporter, exitstatus, config):
    if not _is_verbose_test_python_run(config):
        return

    profile = getattr(config, "_catalog_profile", None)
    runtime = getattr(config, "_spark_runtime", None)
    if profile is not None or runtime is not None:
        terminalreporter.section("test/python environment", sep="-", blue=True, bold=False)
        if profile is not None:
            terminalreporter.line(
                f"active catalog: {profile.name} (capabilities: {', '.join(sorted(profile.capabilities)) or 'none'})"
            )
        if runtime is not None:
            terminalreporter.line(
                f"spark runtime: {runtime.name} (capabilities: {', '.join(sorted(runtime.capabilities)) or 'none'})"
            )

    requirement_skips = getattr(config, "_requirement_skip_log", [])
    if not requirement_skips:
        return

    terminalreporter.section("test/python requirement skips", sep="-", blue=True, bold=False)
    for nodeid, failures in requirement_skips:
        terminalreporter.line(nodeid)
        for failure in failures:
            terminalreporter.line(f"  - {failure}")
