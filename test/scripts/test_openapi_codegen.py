from pathlib import Path
import sys

import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from generate_cpp_code import CPPClass, generate, to_snake_case
from parse_openapi_spec import OpenAPISpec, SchemaReferenceProperty


@pytest.fixture(scope="module")
def spec():
    return OpenAPISpec()


def render_class(spec, name):
    cpp_class = CPPClass(name, spec)
    return cpp_class, "\n".join(cpp_class.write_header()), "\n".join(cpp_class.write_source())


def test_parser_uses_supplied_spec_path(tmp_path):
    spec_path = tmp_path / "minimal.yaml"
    spec_path.write_text(
        """
components:
  schemas:
    OnlySchema:
      type: string
  responses: {}
"""
    )

    spec = OpenAPISpec(spec_path)
    assert set(spec.schemas) == {"OnlySchema"}


def test_all_vendored_schemas_render(spec, tmp_path):
    generate(spec, tmp_path)
    headers = tmp_path / "include/rest_catalog/objects"
    sources = tmp_path / "rest_catalog/objects"
    includes = (headers / "list.hpp").read_text().splitlines()
    cmake = (sources / "CMakeLists.txt").read_text().splitlines()
    for name in spec.schemas:
        stem = to_snake_case(name)
        assert f'#include "rest_catalog/objects/{stem}.hpp"' in includes
        assert f"{stem}.cpp" in cmake
        assert f"class {name}" in (headers / f"{stem}.hpp").read_text()
        assert f"{name}::TryFromJSON" in (sources / f"{stem}.cpp").read_text()


def test_inline_one_of_variant_becomes_nested_schema(spec):
    schema = spec.parsed_schemas["FunctionDataType"]

    assert isinstance(schema.one_of[0], SchemaReferenceProperty)
    assert schema.one_of[0].ref == "FunctionDataTypeOneOf1"

    _, header, source = render_class(spec, "FunctionDataType")
    assert "class FunctionDataTypeOneOf1" in header
    assert "FunctionDataType::FunctionDataTypeOneOf1::TryFromJSON" in source


def test_table_requirement_uses_discriminator_union(spec):
    schema = spec.parsed_schemas["TableRequirement"]

    assert [item.ref for item in schema.one_of][:2] == ["AssertCreate", "AssertTableUUID"]
    assert not spec.parsed_schemas["AssertCreate"].all_of

    _, header, source = render_class(spec, "TableRequirement")
    assert "optional<AssertCreate> assert_create" in header
    assert 'if (discriminator == "assert-create")' in source
    assert "unknown discriminator value" in source


def test_overlapping_primitive_one_of_keeps_all_matching_views(spec):
    cpp_class, _, source = render_class(spec, "PrimitiveTypeValue")

    assert not cpp_class.one_of
    assert spec.parsed_schemas["PrimitiveTypeValue"].one_of[0].ref == "NullTypeValue"
    assert len(cpp_class.any_of) == 17
    assert "integer_type_value.emplace()" in source
    assert "long_type_value.emplace()" in source
    assert "string_type_value.emplace()" in source


def test_predicate_accepts_canonical_boolean_constants(spec):
    schema = spec.parsed_schemas["Predicate"]

    assert schema.one_of[0].ref == "PredicateOneOf1"
    assert spec.parsed_schemas["PredicateOneOf1"].primitive_type == "boolean"

    cpp_class, header, source = render_class(spec, "Predicate")
    assert not cpp_class.supports_json_object_population()
    assert "optional<PredicateOneOf1> predicate_one_of_1" in header
    assert "predicate_one_of_1->TryFromJSON(obj)" in source
    assert "return predicate_one_of_1->ToJSON(writer)" in source


def test_variant_type_is_checked_before_primitive_type(spec):
    _, _, type_source = render_class(spec, "Type")
    assert type_source.index("variant_type->TryFromJSON(obj)") < type_source.index("primitive_type->TryFromJSON(obj)")
    _, _, variant_source = render_class(spec, "VariantType")
    assert 'value != "variant"' in variant_source


def test_predicates_keep_legacy_operands_and_support_value_expressions(spec):
    _, header, source = render_class(spec, "ComparisonPredicate")
    assert "unique_ptr<ValueExpression> left" in header
    assert "unique_ptr<ValueExpression> right" in header
    assert "optional<Term> term" in header
    assert "optional<Literal> value" in header
    assert "required property 'term' is missing" not in source
    assert "required property 'value' is missing" not in source

    _, _, literals_source = render_class(spec, "Literals")
    assert "if (obj.IsArray())" in literals_source
    assert "Literal value_item" in literals_source

    _, _, argument_source = render_class(spec, "FunctionArgument")
    assert "value_expression->TryFromJSON(obj)" in argument_source
    assert "predicate->TryFromJSON(obj)" in argument_source
    assert "none of the anyOf candidates matched" in argument_source


def test_read_restriction_actions_use_discriminator_union(spec):
    _, header, source = render_class(spec, "Action")
    assert "optional<MaskToFixedValue> mask_to_fixed_value" in header
    assert 'if (discriminator == "mask-alphanum")' in source
    assert "unknown discriminator value" in source

    _, action_header, action_source = render_class(spec, "MaskToFixedValue")
    assert "int32_t field_id" in action_header
    assert 'action != "mask-to-fixed-value"' in action_source


def test_inherited_const_and_array_valued_map_are_generated(spec):
    _, _, update_source = render_class(spec, "RemoveStatisticsUpdate")
    assert 'action_refinement != "remove-statistics"' in update_source

    _, map_header, map_source = render_class(spec, "MultiValuedMap")
    assert "case_insensitive_map_t<vector<string>> additional_properties" in map_header
    assert "tmp.emplace_back(std::move(tmp_item))" in map_source
    assert "value_json.Append(value_json_item_json)" in map_source

    _, nullable_header, nullable_source = render_class(spec, "AssertRefSnapshotId")
    assert "optional<int64_t> snapshot_id" in nullable_header
    assert 'obj.Add("snapshot-id", writer.CreateNull())' in nullable_source
    assert nullable_source.count('obj.Add("snapshot-id", writer.CreateNull())') == 1

    transaction_source = (REPO_ROOT / "src/catalog/rest/transaction/iceberg_transaction.cpp").read_text()
    assert "AddExplicitNullSnapshotIds" not in transaction_source


def test_table_metadata_accepts_null_current_snapshot_without_patching_spec(spec):
    schema = spec.parsed_schemas["TableMetadata"]

    assert schema.properties["current-snapshot-id"].nullable is True

    _, _, source = render_class(spec, "TableMetadata")
    assert "if (current_snapshot_id_val.IsNull())" in source
    assert "property is explicitly nullable" in source


def test_deprecated_v1_table_metadata_fields_are_generated(spec):
    _, table_header, _ = render_class(spec, "TableMetadata")
    assert "optional<Schema> schema" in table_header
    assert "optional<vector<PartitionField>> partition_spec" in table_header

    _, snapshot_header, snapshot_source = render_class(spec, "Snapshot")
    assert "optional<string> manifest_list" in snapshot_header
    assert "optional<vector<string>> manifests" in snapshot_header
    assert "required property 'manifest-list' is missing" not in snapshot_source


def test_openapi_31_null_syntax_and_nullable_references(tmp_path):
    spec_path = tmp_path / "nullable.yaml"
    spec_path.write_text(
        """
openapi: 3.1.1
components:
  schemas:
    NullableInteger:
      type: [integer, "null"]
      format: int64
    Container:
      type: object
      required:
        - required-value
      properties:
        required-value:
          oneOf:
            - type: string
            - type: "null"
        optional-value:
          type: [string, "null"]
        strict-value:
          type: string
        referenced-value:
          $ref: '#/components/schemas/NullableInteger'
  responses: {}
"""
    )

    spec = OpenAPISpec(spec_path)
    container = spec.parsed_schemas["Container"]
    assert spec.parsed_schemas["NullableInteger"].nullable is True
    assert container.properties["required-value"].nullable is True
    assert container.properties["optional-value"].nullable is True
    assert container.properties["strict-value"].nullable is None
    assert container.properties["referenced-value"].nullable is True

    _, header, source = render_class(spec, "Container")
    assert "optional<string> required_value" in header
    assert "optional<NullableInteger> referenced_value" in header
    assert "if (required_value_val.IsNull())" in source
    assert "if (optional_value_val.IsNull())" in source
    assert "if (referenced_value_val.IsNull())" in source
    assert "if (strict_value_val.IsNull())" not in source


def test_nullable_page_token_reference_collapses_null_to_missing(spec):
    schema = spec.parsed_schemas["ListTablesResponse"]

    assert spec.parsed_schemas["PageToken"].nullable is True
    assert schema.properties["next-page-token"].nullable is True

    _, _, source = render_class(spec, "ListTablesResponse")
    null_branch = source.index("if (next_page_token_val.IsNull())")
    parse_branch = source.index("next_page_token_tmp.TryFromJSON(next_page_token_val)")
    assert null_branch < parse_branch


def test_field_statistics_uses_64_bit_total_bytes(spec):
    _, header, source = render_class(spec, "FieldStatistics")
    assert "optional<int64_t> total_bytes" in header
    assert 'obj.GetMember("total-bytes")' in source
    assert 'obj.Add("total-bytes", total_bytes_json)' in source


def test_nullable_namespace_properties_keep_the_map_representation(spec):
    prop = spec.parsed_schemas["GetNamespaceResponse"].properties["properties"]
    assert prop.nullable
    assert prop.default == {}
    _, header, source = render_class(spec, "GetNamespaceResponse")
    assert "optional<case_insensitive_map_t<string>> properties" in header
    assert source.index("if (properties_val.IsNull())") < source.index("properties_val.IterateObject")
