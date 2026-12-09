import os
import subprocess
import tempfile
import textwrap
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator, Sequence


REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_TEST_CONFIG = REPO_ROOT / "test" / "configs" / "fixture.json"

STANDARD_PREAMBLE = """
require-env CATALOG_TEST_CONFIG_SETUP

require avro

require parquet

require iceberg

require httpfs

require core_functions

# Do not ignore 'HTTP' error messages!
set ignore_error_messages

statement ok
set enable_logging=true

statement ok
set logging_level='debug'
"""


class DuckDBUnittestRunner:
    def __init__(
        self,
        unittest_binary: str,
        *,
        test_config: Path | str = DEFAULT_TEST_CONFIG,
        env: dict[str, str] | None = None,
        print_stdin: bool = False,
    ) -> None:
        self.unittest_binary = unittest_binary
        self.test_config = Path(test_config)
        self.env = env
        self.print_stdin = print_stdin
        self.stdin_log: list[str] = []
        self.active = False

    def __enter__(self):
        self.active = True
        self.stdin_log.clear()
        self.send(STANDARD_PREAMBLE)
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> bool:
        self.active = False
        if exc_type is not None:
            return False
        script = self.stdin_text
        if self.print_stdin:
            print(f"DuckDBUnittestRunner script:\n{script}", end="")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).resolve() / "python.test"
            path.write_text(script, encoding="utf-8")
            result = subprocess.run(
                [
                    self.unittest_binary,
                    "--test-root",
                    str(path.parent),
                    "--test-config",
                    str(self.test_config),
                    "--fail-require-skip",
                    str(path),
                ],
                cwd=REPO_ROOT,
                capture_output=True,
                text=True,
                env={**os.environ, **(self.env or {})},
            )
        if result.returncode:
            raise AssertionError(
                f"sqllogictest exited with code {result.returncode}\n{script}\n{result.stdout}\n{result.stderr}"
            )
        return False

    def send(self, text: str) -> None:
        if not self.active:
            raise RuntimeError("DuckDBUnittestRunner is not active")
        block = textwrap.dedent(text).strip()
        if block:
            self.stdin_log.append(block)

    @property
    def stdin_text(self) -> str:
        if not self.stdin_log:
            return ""
        return "\n\n".join(self.stdin_log) + "\n\n"

    @staticmethod
    def _header(prefix: str, connection: str | None = None) -> str:
        if connection is None:
            return prefix
        return f"{prefix} {connection}"

    def statement_ok(self, sql: str, *, connection: str | None = None) -> None:
        self.send(f"{self._header('statement ok', connection)}\n{textwrap.dedent(sql).strip()}")

    def statement_error(self, sql: str, expected_error: str | None = None, *, connection: str | None = None) -> None:
        block = f"{self._header('statement error', connection)}\n{textwrap.dedent(sql).strip()}"
        if expected_error is not None:
            block += f"\n----\n{textwrap.dedent(expected_error).strip()}"
        self.send(block)

    @contextmanager
    def with_transaction(self, commit: bool = True, *, connection: str | None = None) -> Iterator[None]:
        self.statement_ok("begin transaction", connection=connection)
        try:
            yield
        except BaseException:
            self.statement_ok("abort", connection=connection)
            raise
        else:
            self.statement_ok("commit" if commit else "abort", connection=connection)

    def query(
        self,
        column_types: str,
        sql: str,
        expected_rows: Sequence[Sequence[object]],
        *,
        connection: str | None = None,
    ) -> None:
        rows = []
        for row in expected_rows:
            if isinstance(row, (str, bytes)) or len(row) != len(column_types):
                raise ValueError(f"Expected {len(column_types)} values for query type '{column_types}', got {len(row)}")
            rows.append("\t".join(self._format_value(value) for value in row))

        expected = "\n".join(rows)
        self.send(
            f"{self._header(f'query {column_types}', connection)}\n{textwrap.dedent(sql).strip()}\n----\n{expected}"
        )

    @staticmethod
    def _format_value(value: object) -> str:
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return str(value).lower()
        return str(value)
