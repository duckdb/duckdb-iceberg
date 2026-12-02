import subprocess
import sys

import pytest

from scripts.data_generators.integration_config import REPO_ROOT
from scripts.data_generators.tests import IcebergTest


def _generator_id(test_class: type[IcebergTest]) -> str:
    module_name = test_class.__module__
    package_prefix = "scripts.data_generators.tests."
    if module_name.startswith(package_prefix):
        module_name = module_name[len(package_prefix):]
    return module_name.rsplit(".__init__", 1)[0]


@pytest.fixture(params=IcebergTest.registry, ids=_generator_id)
def generator_case(request: pytest.FixtureRequest) -> IcebergTest:
    return request.param()


def test_v4_reference_append(active_catalog: str) -> None:
    if active_catalog != "fixture-latest":
        pytest.skip("V4 root-manifest writes have been verified on fixture-latest")
    # Spark keeps Iceberg on the JVM classpath for its lifetime. Isolate the nightly
    # writer from the released runtime used by the remaining generator cases.
    subprocess.run([sys.executable, "-m", "scripts.data_generators.fixture_v4"], cwd=REPO_ROOT, check=True)


def test_generate_table(generator_case: IcebergTest, iceberg_connection) -> None:
    generator_case.generate(iceberg_connection)
