"""Regenerate the sqllogictests and their local reference tables from a pinned checkout."""

import argparse
import json
import os
import re
import shutil
import subprocess
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

PIN = 'ee87d1e8b9a24d192f7dc9e9c276622925bb7e38'
ROOT = Path(__file__).resolve().parents[2]
TESTS = Path('test/sql/local/iceberg_verification')
DATA = Path('data/persistent/iceberg_verification')

# The full run includes these known differences as well as upstream's advisory cases.
OUTSTANDING = {
    'reject-identifier-field-does-not-exist',
    'reject-identifier-optional-field',
    'reject-identifier-double-field',
    'reject-identifier-float-field',
    'reject-identifier-non-primitive-field',
    'reject-identifier-nested-in-list',
    'reject-identifier-nested-in-map-value',
    'reject-identifier-map-key',
    'reject-identifier-nested-in-optional-struct',
    'reject-unknown-required',
    'geography-default',
    'geography-unknown-algorithm',
}

SQL_TYPES = {
    'boolean': 'BOOLEAN',
    'int': 'INTEGER',
    'long': 'BIGINT',
    'float': 'FLOAT',
    'double': 'DOUBLE',
    'string': 'VARCHAR',
    'date': 'DATE',
    'time': 'TIME',
    'timestamp': 'TIMESTAMP',
    'timestamptz': 'TIMESTAMP WITH TIME ZONE',
    'timestamp_ns': 'TIMESTAMP_NS',
    'timestamptz_ns': 'TIMESTAMPTZ_NS',
    'binary': 'BLOB',
    'uuid': 'UUID',
    'unknown': '"NULL"',
    'variant': 'VARIANT',
    'struct': 'STRUCT',
    'map': 'MAP',
    'list': 'LIST',
}


def quote(value):
    return "'" + value.replace("'", "''") + "'"


def sql_type(t):
    """Map the oracle's decoded type to the spelling of a DuckDB logical type."""
    if isinstance(t, dict):
        kind = t['type']
        if kind == 'decimal':
            return f"DECIMAL({t['precision']},{t['scale']})"
        if kind == 'fixed':
            return f"ICEBERG_FIXED({t['length']})"
        if kind == 'geometry':
            return f"GEOMETRY({quote(t['crs'])})"
        if kind == 'geography':
            return f"geography({t['crs']}, {t['algorithm']})"
        return SQL_TYPES[kind]
    if t.startswith('decimal('):
        return t.upper().replace(' ', '')
    if t.startswith('fixed['):
        return 'ICEBERG_FIXED(' + t[6:-1] + ')'
    if t.startswith('geometry('):
        return f'GEOMETRY({quote(t[9:-1])})'
    if t.startswith('geography('):
        return t
    return SQL_TYPES[t]


def cell(value):
    if value is None:
        return 'NULL'
    if isinstance(value, bool):
        return str(value).lower()
    return str(value)


def query(sql, rows, columns):
    return f"query {'I' * columns}\n{sql};\n----\n" + '\n'.join('\t'.join(map(cell, row)) for row in rows)


def flatten(t, field_id, name, required, parent=None):
    yield [field_id, name, parent, required, sql_type(t)]
    kind = t['type']
    if kind == 'struct':
        for f in t['fields']:
            yield from flatten(f['type'], f['id'], f['name'], f['required'], field_id)
    elif kind == 'list':
        yield from flatten(t['element'], t['element-id'], 'element', t['element-required'], field_id)
    elif kind == 'map':
        yield from flatten(t['key'], t['key-id'], 'key', True, field_id)
        yield from flatten(t['value'], t['value-id'], 'value', t['value-required'], field_id)


def schema_case(case, surface):
    schema = case['input']
    if surface == 'types':
        # Keep the wrapper outside the field ID spaces exercised by the nested cases.
        schema = {
            'schema-id': 0,
            'type': 'struct',
            'fields': [{'id': 100, 'name': 'v', 'required': False, 'type': schema}],
        }
    schema_json = quote(json.dumps(schema, separators=(',', ':'), ensure_ascii=False))
    serialize = 'canonical' in case
    source = f'iceberg_test_schema({schema_json}, {str(serialize).lower()})'
    if not case['valid']:
        # Accept either metadata error category, but never an internal, binder, or I/O error.
        return f'statement error\nSELECT * FROM {source};\n----\n<REGEX>:.*Invalid (Input|Configuration) Error:.*'
    decoded = case['decoded']
    if surface == 'schema':
        ids = sorted(decoded['identifier-field-ids'])
        rows = [
            [decoded['schema-id'], ids, f['id'], f['name'], f['parent'], f['required'], sql_type(f['type']), f['doc']]
            for f in decoded['fields']
        ]
        return query('SELECT * EXCLUDE (canonical)\nFROM ' + source, rows, 8)
    rows = list(flatten(decoded, 100, 'v', False))
    cols = 'field_id, name, parent, required, type'
    if serialize:
        cols += ', canonical'
        for row in rows:
            row.append(case['canonical'])
    return query(f'SELECT {cols}\nFROM ' + source, rows, len(rows[0]))


def values_sql(values, t):
    # Cast the elements at full precision. In particular, keep longs out of floating point and preserve nanoseconds.
    if t == 'binary' or t.startswith('fixed['):
        literals = ['NULL' if v is None else f'from_hex({quote(v)})' for v in values]
        dtype = 'BLOB'
    else:
        literals = ['NULL' if v is None else quote(cell(v)) for v in values]
        # The helper constructs the source type even for null-only unknown/geospatial vectors.
        dtype = 'VARCHAR' if all(v is None for v in values) else sql_type(t)
    return '[' + ', '.join(literals) + f']::{dtype}[]'


def transform_case(case):
    args, expected = case['input'], case['decoded']
    src = args['source_type']
    inputs = values_sql(args['values'], src)
    allowed = ', '.join(quote(sql_type(t)) for t in expected['result_types'])
    expected_values = values_sql(expected['values'], expected['result_types'][0])
    op = args['transform']
    scalar = re.fullmatch(r'(bucket|truncate)\[(\d+)\]', op)
    if scalar:
        func, parameter = scalar.groups()
        if src.startswith('fixed['):
            inputs += f'::{sql_type(src)}[]'
        actual = (
            f'(SELECT pos, iceberg_{func}({parameter}, v) AS val, typeof(val) AS result_type\n'
            f'      FROM unnest({inputs}) WITH ORDINALITY input(v, pos))'
        )
    else:
        actual = f'iceberg_test_transform({quote(op)}, {quote(src)},\n    {inputs})'
    # Return all differing positions, including missing/extra rows. Void can return either allowed type.
    compare = 'a.val IS NOT NULL' if all(v is None for v in expected['values']) else 'a.val IS DISTINCT FROM e.val'
    return query(
        f"SELECT coalesce(a.pos, e.pos), a.result_type, a.val, e.val\n"
        f"FROM {actual} a\n"
        f"FULL JOIN unnest({expected_values}) WITH ORDINALITY e(val, pos) USING (pos)\n"
        f"WHERE a.pos IS NULL OR e.pos IS NULL OR a.result_type NOT IN ({allowed}) OR {compare}\nORDER BY 1",
        [],
        4,
    )


def scan_cell(value, t):
    if value is None:
        return 'NULL'
    if t == 'timestamptz':
        instant = datetime.fromisoformat(value.replace('Z', '+00:00')).astimezone(timezone.utc)
        return instant.strftime('%Y-%m-%d %H:%M:%S.%f').rstrip('0').rstrip('.') + '+00'
    if isinstance(t, dict):
        if t['type'] == 'struct':
            parts = [f"{quote(f['name'])}: {scan_cell(value[str(f['id'])], f['type'])}" for f in t['fields']]
            return '{' + ', '.join(parts) + '}'
        if t['type'] == 'list':
            return '[' + ', '.join(scan_cell(v, t['element']) for v in value) + ']'
        if t['type'] == 'map':
            pairs = sorted(zip(value['keys'], value['values']))
            return '{' + ', '.join(f"{scan_cell(k, t['key'])}={scan_cell(v, t['value'])}" for k, v in pairs) + '}'
    return cell(value)


def reference_tables(upstream):
    source = upstream / 'reference-tables'
    cases = []
    for entry in json.loads((source / 'index.json').read_text())['tables']:
        name = entry['name']
        for directory in ['metadata', 'data']:
            shutil.copytree(source / name / directory, ROOT / DATA / name / directory, dirs_exist_ok=True)
        metadata_path = source / entry['metadata']
        metadata = json.loads(metadata_path.read_text())
        version = re.fullmatch(r'v(\d+)\.metadata\.json', metadata_path.name)[1]
        for snapshot in json.loads((source / name / 'expected/scan.json').read_text())['snapshots']:
            sid = snapshot['snapshot-id']
            meta_snapshot = next(s for s in metadata['snapshots'] if s['snapshot-id'] == int(sid))
            schema = next(s for s in metadata['schemas'] if s['schema-id'] == meta_snapshot['schema-id'])
            # Sort map entries for a comparison independent of physical order. Keep lists and duplicate rows intact.
            cols = [
                (
                    f"map_from_entries(list_sort(map_entries({f['name']})))"
                    if isinstance(f['type'], dict) and f['type']['type'] == 'map'
                    else '"' + f['name'] + '"'
                )
                for f in schema['fields']
            ]
            rows = [[scan_cell(row[str(f['id'])], f['type']) for f in schema['fields']] for row in snapshot['rows']]
            rows.sort(key=lambda row: int(row[0]))
            sql = (
                f"SELECT {', '.join(cols)}\nFROM iceberg_scan('{{WORKING_DIRECTORY}}/{DATA.as_posix()}/{name}',\n"
                f"    version = '{version}', snapshot_from_id = {sid}, allow_moved_paths = true)\nORDER BY id"
            )
            cases.append(f'# {name} @ {sid}\n' + query(sql, rows, len(cols)))
    return cases


def write_test(name, blocks, strict=False):
    path = TESTS / f'{name}.test'
    (ROOT / path).parent.mkdir(parents=True, exist_ok=True)
    notice_dir = Path(os.path.relpath(TESTS, path.parent)).as_posix()
    header = [
        f'# name: {path.as_posix()}\n# description: Apache Iceberg verification, {path.stem.replace("_", " ")}\n# group: [{path.parent.name}]',
        f'# Generated by test/verification/seed.py from apache/iceberg-verification@{PIN}. '
        f'Apache-2.0 (see {notice_dir}/LICENSE and {notice_dir}/NOTICE).',
    ]
    if strict:
        header.append('require-env ICEBERG_VERIFY_ALL')
    header.append('include test/sql/init_requires')
    if name not in ('reference_tables', 'transform_bucket', 'transform_truncate'):
        header.append('require iceberg_verification')
    if name == 'reference_tables' or name.startswith('transform_'):
        header.extend(['require icu', "statement ok\nSET TimeZone = 'UTC';"])
    (ROOT / path).write_text('\n\n'.join(header + [block.rstrip() for block in blocks]) + '\n', encoding='utf-8')


def main(upstream):
    revision = subprocess.check_output(['git', '-C', upstream, 'rev-parse', 'HEAD'], text=True).strip()
    if revision != PIN:
        raise ValueError(f'Expected upstream {PIN}, found {revision}')
    changes = subprocess.check_output(
        [
            'git',
            '-C',
            upstream,
            'status',
            '--porcelain',
            '--untracked-files=all',
            '--',
            'reference-tables',
            'table-spec',
            'LICENSE',
            'NOTICE',
        ],
        text=True,
    )
    if changes:
        raise ValueError('Upstream fixture files differ from the pinned revision')
    groups = defaultdict(list)
    for path in sorted((upstream / 'table-spec').glob('*/*/cases.json')):
        surface, group = path.parts[-3:-1]
        for case in json.loads(path.read_text())['cases']:
            key = case['id']
            if surface == 'partition-transforms':
                name, block = f'transform_{group}', transform_case(case)
            elif surface in ('types', 'schema'):
                name, block = f'{surface}_{group}', schema_case(case, surface)
            else:
                raise ValueError(f'Unknown fixture surface: {surface}')
            label = ' (advisory)' if case.get('normative_level') == 'should' else ''
            if key in OUTSTANDING or label:
                name = f'full/{surface}_{key}'.replace('-', '_')
            groups[name].append(f'# {key}{label}\n{block}')
    groups['reference_tables'] = reference_tables(upstream)
    for name, blocks in groups.items():
        write_test(name, blocks, strict=name.startswith('full/'))
    # Moving a corrected case into the regular suite retires its old opt-in test.
    for path in (ROOT / TESTS).rglob('*.test'):
        name = path.relative_to(ROOT / TESTS).with_suffix('').as_posix()
        if name not in groups and '# Generated by test/verification/seed.py from ' in path.read_text(encoding='utf-8'):
            path.unlink()
    for name in ['LICENSE', 'NOTICE']:
        shutil.copyfile(upstream / name, ROOT / DATA / name)
        shutil.copyfile(upstream / name, ROOT / TESTS / name)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('checkout', type=Path)
    main(parser.parse_args().checkout.resolve())
