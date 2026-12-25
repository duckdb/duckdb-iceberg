"""Generate DuckDB REST catalog value classes from the vendored Iceberg schemas."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path

from parse_openapi_spec import (
    OpenAPISpec,
    Property,
    ArrayProperty,
    PrimitiveProperty,
    SchemaReferenceProperty,
    ObjectProperty,
    reference_name,
)


SOURCE_ROOT = Path(__file__).resolve().parents[1] / "src"
# Names used in Iceberg which conflict with C++ keywords or generated local variables.
RESERVED_NAMES = {
    "namespace",
    "class",
    "template",
    "operator",
    "private",
    "public",
    "protected",
    "virtual",
    "default",
    "delete",
    "final",
    "override",
    "error",
    "doc",
}


def to_snake_case(name: str) -> str:
    # Keep existing C++ names for acronyms and numbers (e.g. Sha256Global).
    return re.sub(r"(?<=[a-z])(?=[^a-z])", "_", name).lower()


def member_name(key: str) -> str:
    name = key.replace("-", "_")
    return "_" + name if name in RESERVED_NAMES else name


HEADER_FORMAT = """
#pragma once

#include "duckdb/common/json_document.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
{ADDITIONAL_HEADERS}

namespace duckdb {{
namespace rest_api_objects {{

{FORWARD_DECLARATIONS}

{CLASS_DECLARATION}

}} // namespace rest_api_objects
}} // namespace duckdb
"""

SOURCE_FORMAT = """
#include "rest_catalog/objects/{HEADER_NAME}.hpp"

#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "rest_catalog/objects/json_utils.hpp"
#include "rest_catalog/objects/list.hpp"

namespace duckdb {{
namespace rest_api_objects {{

{CLASS_DEFINITION}

}} // namespace rest_api_objects
}} // namespace duckdb
"""

JSON_UTILS_HEADER = """
#pragma once

#include "duckdb/common/json_document.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {
namespace rest_api_objects {
namespace json_utils {

inline bool IsNull(const JSONValue &value) {
	return value.IsNull();
}

inline void *GetNull(const JSONValue &value) {
	return nullptr;
}

inline bool IsString(const JSONValue &value) {
	return value.IsString();
}

inline string GetString(const JSONValue &value) {
	return value.GetString();
}

inline bool IsInteger(const JSONValue &value) {
	return value.IsInteger();
}

inline bool IsUnsignedInteger(const JSONValue &value) {
	return value.GetType() == JSONValueType::UNSIGNED_INTEGER;
}

inline bool IsBoolean(const JSONValue &value) {
	return value.GetType() == JSONValueType::BOOLEAN;
}

inline bool GetBoolean(const JSONValue &value) {
	return value.GetBoolean();
}

inline bool IsNumber(const JSONValue &value) {
	return value.IsInteger() || value.GetType() == JSONValueType::DOUBLE;
}

inline int64_t GetSignedInteger(const JSONValue &value) {
	return value.GetType() == JSONValueType::SIGNED_INTEGER ? value.GetSignedInteger()
	                                                        : static_cast<int64_t>(value.GetUnsignedInteger());
}

inline uint64_t GetUnsignedInteger(const JSONValue &value) {
	return value.GetType() == JSONValueType::UNSIGNED_INTEGER
	           ? value.GetUnsignedInteger()
	           : static_cast<uint64_t>(value.GetSignedInteger());
}

inline double GetNumber(const JSONValue &value) {
	return value.IsInteger() ? static_cast<double>(GetSignedInteger(value)) : value.GetDouble();
}

inline string GetTypeDescription(const JSONValue &value) {
	return StringUtil::Format("JSON type %d", static_cast<int>(value.GetType()));
}

} // namespace json_utils
} // namespace rest_api_objects
} // namespace duckdb
"""

CMAKE_LISTS_FORMAT = """
add_library(
    rest_catalog_objects
    OBJECT
{ALL_SOURCE_FILES}
)

set(ALL_OBJECT_FILES
    ${{ALL_OBJECT_FILES}} $<TARGET_OBJECTS:rest_catalog_objects>
    PARENT_SCOPE)
"""


@dataclass(frozen=True)
class Primitive:
    cpp: str
    check: str
    get: str
    create: str


PRIMITIVES = {
    "null": Primitive("void*", "IsNull", "GetNull", "CreateNull"),
    "string": Primitive("string", "IsString", "GetString", "CreateString"),
    "boolean": Primitive("bool", "IsBoolean", "GetBoolean", "CreateBoolean"),
    "integer": Primitive("int32_t", "IsInteger", "GetSignedInteger", "CreateSignedInteger"),
    "number": Primitive("double", "IsNumber", "GetNumber", "CreateDouble"),
}
INT64 = Primitive("int64_t", "IsInteger", "GetSignedInteger", "CreateSignedInteger")


def primitive_type(prop: PrimitiveProperty) -> Primitive:
    if prop.primitive_type == "integer" and prop.format == "int64":
        return INT64
    return PRIMITIVES[prop.primitive_type]


@dataclass
class Member:
    name: str
    schema: Property
    cpp_type: str
    pointer: bool
    guarded: bool

    @property
    def wrapped(self):
        return self.guarded and not self.pointer

    def declaration(self):
        storage = f"optional<{self.cpp_type}>" if self.wrapped else self.cpp_type
        initializer = (
            " = nullptr"
            if isinstance(self.schema, PrimitiveProperty) and self.schema.primitive_type == "null" and not self.wrapped
            else ""
        )
        return f"{storage} {self.name}{initializer};"

    def present(self):
        return f"{self.name}.has_value()" if self.wrapped else f"{self.name} != nullptr"

    def activate(self):
        if self.pointer:
            return f"{self.name} = make_uniq<{self.schema.ref}>();"
        return f"{self.name}.emplace();"

    def reset(self):
        return f"{self.name} = {'nullptr' if self.pointer else 'nullopt'};"


@dataclass
class Field:
    key: str
    member: Member
    required: bool


def references(schema: Property):
    if isinstance(schema, SchemaReferenceProperty):
        yield schema.ref
    elif isinstance(schema, ArrayProperty):
        yield from references(schema.item_type)
    elif isinstance(schema, ObjectProperty):
        for item in [*schema.all_of, *schema.one_of, *schema.any_of, *schema.properties.values()]:
            yield from references(item)
        if schema.additional_properties:
            yield from references(schema.additional_properties)


def object_like(schema: Property, spec: OpenAPISpec, seen=frozenset()) -> bool:
    """Can this schema serialize directly into a containing JSON object?"""
    if isinstance(schema, SchemaReferenceProperty):
        return schema.ref in seen or object_like(spec.parsed_schemas[schema.ref], spec, seen | {schema.ref})
    if not isinstance(schema, ObjectProperty):
        return False
    variants = schema.one_of
    if not (schema.properties or schema.additional_properties or schema.all_of):
        variants = variants or schema.any_of
    return all(object_like(item, spec, seen) for item in variants)


def inherited_keys(obj: ObjectProperty, schemas: dict[str, Property], seen=frozenset()) -> set[str]:
    keys = set()
    for base in obj.all_of:
        parent = schemas[base.ref]
        if isinstance(parent, ObjectProperty) and base.ref not in seen:
            base_keys = set(parent.properties) | inherited_keys(parent, schemas, seen | {base.ref})
            if keys & base_keys:
                raise ValueError(f"Overlapping allOf properties in {base.ref}: {sorted(keys & base_keys)}")
            keys.update(base_keys)
    return keys


class CPPClass:
    """A generated class. Read, copy and write all use the same member layout."""

    def __init__(self, name: str, spec: OpenAPISpec):
        self.name = name
        self.spec = spec
        self.schema = spec.parsed_schemas[name]
        self.members = []
        self.fields = []
        self.refinements = []
        self.all_of = []
        self.one_of = []
        self.any_of = []
        self.tag_key = None
        self.tags = {}
        if isinstance(self.schema, ObjectProperty):
            self._object_members(self.schema)
        else:
            self.member("value", self.schema)

        self.refs = set(references(self.schema))
        self.nested = [CPPClass(ref, spec) for ref in sorted(self.refs - spec.schemas.keys())]
        for child in self.nested:
            self.refs.update(child.refs)

    def is_pointer(self, prop: Property) -> bool:
        return isinstance(prop, SchemaReferenceProperty) and prop.ref in self.spec.recursive_schemas

    def cpp_type(self, prop: Property) -> str:
        if isinstance(prop, PrimitiveProperty):
            return primitive_type(prop).cpp
        if isinstance(prop, SchemaReferenceProperty):
            return f"unique_ptr<{prop.ref}>" if self.is_pointer(prop) else prop.ref
        if isinstance(prop, ArrayProperty):
            return f"vector<{self.cpp_type(prop.item_type)}>"
        if prop.additional_properties:
            value = self.cpp_type(prop.additional_properties)
            # Puffin writers supply case-sensitive blob property keys.
            if self.name == "BlobMetadata":
                return f"unordered_map<string, {value}>"
            return f"case_insensitive_map_t<{value}>"
        # Generated objects outlive the JSONDocument used during parsing. Own the unmodeled JSON.
        return "string"

    def member(self, name: str, prop: Property, guarded=False) -> Member:
        member = Member(name, prop, self.cpp_type(prop), self.is_pointer(prop), guarded)
        self.members.append(member)
        return member

    def _object_members(self, obj: ObjectProperty):
        schemas = self.spec.parsed_schemas
        # Iceberg's primitive alternatives overlap in JSON. Keep every match so
        # the caller can choose using its Iceberg field type (e.g. int vs long).
        primitive_union = obj.one_of and all(isinstance(schemas[r.ref], PrimitiveProperty) for r in obj.one_of)
        if obj.discriminator:
            self.tag_key = obj.discriminator["propertyName"]
            self.tags = {reference_name(ref): tag for tag, ref in obj.discriminator.get("mapping", {}).items()}

        for ref in obj.all_of:
            self.all_of.append(self.member(to_snake_case(ref.ref), ref))
        variants = self.any_of if primitive_union or obj.any_of else self.one_of
        for ref in obj.one_of or obj.any_of:
            variants.append(self.member(to_snake_case(ref.ref), ref, guarded=True))

        inherited = inherited_keys(obj, schemas)
        local = obj.properties.keys() - inherited
        for ref in obj.one_of + obj.any_of:
            variant = schemas[ref.ref]
            if isinstance(variant, ObjectProperty):
                overlap = local & (variant.properties.keys() | inherited_keys(variant, schemas))
                if overlap:
                    raise ValueError(f"{self.name} and variant {ref.ref} both declare {sorted(overlap)}")

        # Required fields precede optional fields in the public C++ layout.
        for key in dict.fromkeys([*obj.required, *obj.properties]):
            if key in inherited:
                if key in obj.properties:
                    self.refinements.append(key)
                continue
            prop = obj.properties[key]
            required = key in obj.required
            member = self.member(member_name(key), prop, guarded=not required or bool(prop.nullable))
            self.fields.append(Field(key, member, required))
        if obj.additional_properties:
            self.member("additional_properties", ObjectProperty(additional_properties=obj.additional_properties))

    def supports_json_object_population(self):
        return object_like(self.schema, self.spec)

    def write_header(self):
        name = self.name
        lines = [
            f"class {name} {{",
            "public:",
            f"{name}();",
            f"{name}(const {name} &) = delete;",
            f"{name} &operator=(const {name} &) = delete;",
            f"{name}({name} &&) = default;",
            f"{name} &operator=({name} &&) = default;",
        ]
        for child in self.nested:
            lines.extend(child.write_header())
            lines.append("")
        lines.extend(
            [
                "public:",
                "// Deserialization",
                f"static {name} FromJSON(JSONValue obj);",
                "string TryFromJSON(JSONValue obj);",
                "",
                "// Copy",
                f"{name} Copy() const;",
                "",
                "// Serialization",
            ]
        )
        if self.supports_json_object_population():
            lines.append("void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;")
        lines.extend(["JSONMutableValue ToJSON(JSONWriter &writer) const;", ""])
        if self.members:
            lines.append("public:")
            lines.extend(member.declaration() for member in self.members)
        return lines + ["};"]

    def copy_expression(self, prop, value):
        if self.is_pointer(prop):
            return f"{value} ? make_uniq<{prop.ref}>({value}->Copy()) : nullptr"
        if isinstance(prop, SchemaReferenceProperty):
            return f"{value}.Copy()"
        return value

    def copy_member(self, member: Member):
        source = member.name
        target = f"res.{source}"
        lines = [f"if ({member.present()}) {{"] if member.guarded else []
        if member.wrapped:
            lines.append(f"{target}.emplace();")
            source, target = f"(*{source})", f"(*{target})"
        prop = member.schema
        if isinstance(prop, ArrayProperty):
            item = self.copy_expression(prop.item_type, "item")
            lines.extend(
                [
                    f"{target}.reserve({source}.size());",
                    f"for (auto &item : {source}) {{",
                    f"{target}.emplace_back({item});",
                    "}",
                ]
            )
        elif isinstance(prop, ObjectProperty) and prop.additional_properties:
            value = self.copy_expression(prop.additional_properties, "entry.second")
            lines.extend([f"for (auto &entry : {source}) {{", f"{target}.emplace(entry.first, {value});", "}"])
        else:
            lines.append(f"{target} = {self.copy_expression(prop, source)};")
        if member.guarded:
            lines.append("}")
        return lines

    @staticmethod
    def fail(expression, callback):
        if callback:
            return ["return;"] if expression == "error" else [f"error = {expression};", "return;"]
        return [f"return {expression};"]

    def check_error(self, callback):
        return ["if (!error.empty()) {", *self.fail("error", callback), "}"]

    def type_error(self, target, kind, source):
        return (
            f'StringUtil::Format("{self.name} property \'{target}\' is not of type \'{kind}\', found %s instead", '
            f"json_utils::GetTypeDescription({source}).c_str())"
        )

    def read_value(self, prop: Property, target: str, source: str, callback=False) -> list[str]:
        if isinstance(prop, SchemaReferenceProperty):
            lines = []
            op = "."
            if self.is_pointer(prop):
                lines.append(f"{target} = make_uniq<{prop.ref}>();")
                op = "->"
            return lines + [f"error = {target}{op}TryFromJSON({source});", *self.check_error(callback)]

        if isinstance(prop, PrimitiveProperty):
            kind = primitive_type(prop)
            lines = [
                f"if (json_utils::{kind.check}({source})) {{",
                f"{target} = json_utils::{kind.get}({source});",
            ]
            if kind is INT64:
                lines.extend(
                    [
                        f"}} else if (json_utils::IsUnsignedInteger({source})) {{",
                        f"{target} = json_utils::GetUnsignedInteger({source});",
                    ]
                )
            lines.extend(["} else {", *self.fail(self.type_error(target, prop.primitive_type, source), callback), "}"])
            if prop.const is not None:
                lines.extend(
                    [
                        f"if (!{source}.IsNull() && {target} != {json.dumps(prop.const)}) {{",
                        *self.fail(
                            f'"{self.name} property \'{target}\' does not match its required const value"', callback
                        ),
                        "}",
                    ]
                )
            return lines

        if isinstance(prop, ArrayProperty):
            item = f"{target}_item"
            val = f"{item}_val"
            return [
                f"if ({source}.IsArray()) {{",
                f"{source}.IterateArray([&](JSONValue {val}) {{",
                *self.check_error(True),
                f"{self.cpp_type(prop.item_type)} {item};",
                *self.read_value(prop.item_type, item, val, callback=True),
                f"{target}.emplace_back(std::move({item}));",
                "});",
                *self.check_error(callback),
                "} else {",
                *self.fail(self.type_error(target, "array", source), callback),
                "}",
            ]

        body = (
            self.read_map(prop.additional_properties, source, target, callback)
            if prop.additional_properties
            else [f"{target} = {source}.ToString();"]
        )
        return [
            f"if ({source}.IsObject()) {{",
            *body,
            "} else {",
            *self.fail(f'"{self.name} property \'{target}\' is not of type \'object\'"', callback),
            "}",
        ]

    def read_map(self, value_type, source, target, callback, excluded=()):
        lines = []
        if excluded:
            keys = ", ".join(map(json.dumps, excluded))
            lines.append(f"case_insensitive_set_t handled_properties {{ {keys} }};")
        lines.extend([f"{source}.IterateObject([&](const string &key_str, JSONValue val) {{", *self.check_error(True)])
        if excluded:
            lines.extend(["if (handled_properties.count(key_str)) {", "return;", "}"])
        lines.extend(
            [
                f"{self.cpp_type(value_type)} tmp;",
                *self.read_value(value_type, "tmp", "val", callback=True),
                f"{target}.emplace(key_str, std::move(tmp));",
                "});",
                *self.check_error(callback),
            ]
        )
        return lines

    def read_field(self, field: Field):
        key, member = field.key, field.member
        target = member.name
        source = f"{target}_val"
        prop = member.schema
        lines = [f"auto {source} = obj.GetMember({json.dumps(key)});"]
        if field.required:
            lines.append(f"if (!{source}.IsValid()) {{")
            if prop.default is not None:
                lines.append(f"{target} = {json.dumps(prop.default)};")
            else:
                lines.append(f'return "{self.name} required property \'{key}\' is missing";')
            lines.append("} else {")
        else:
            lines.append(f"if ({source}.IsValid()) {{")
        if prop.nullable:
            lines.append(f"if ({source}.IsNull()) {{")
            lines.append(member.reset() if field.required else "//! do nothing, property is explicitly nullable")
            lines.append("} else {")
        if member.wrapped:
            tmp = f"{target}_tmp"
            lines.extend(
                [f"{member.cpp_type} {tmp};", *self.read_value(prop, tmp, source), f"{target} = std::move({tmp});"]
            )
        else:
            lines.extend(self.read_value(prop, target, source))
        if prop.nullable:
            lines.append("}")
        return lines + ["}"]

    def read_composition(self):
        lines = []
        for base in self.all_of:
            lines.extend(self.read_value(base.schema, base.name, "obj"))
        variants = self.one_of or self.any_of
        if not variants:
            return lines
        if self.one_of and self.tag_key and all(v.schema.ref in self.tags for v in variants):
            lines.extend(
                [
                    f'auto discriminator_val = obj.GetMember({json.dumps(self.tag_key)});',
                    "if (!discriminator_val.IsValid() || !discriminator_val.IsString()) {",
                    f'return "{self.name} discriminator \'{self.tag_key}\' is missing or is not a string";',
                    "}",
                    "string discriminator = discriminator_val.GetString();",
                ]
            )
            for index, variant in enumerate(variants):
                tag = json.dumps(self.tags[variant.schema.ref])
                lines.extend(
                    [
                        f"{'else if' if index else 'if'} (discriminator == {tag}) {{",
                        variant.activate(),
                        f"error = {variant.name}->TryFromJSON(obj);",
                        *self.check_error(False),
                        "}",
                    ]
                )
            return lines + [
                "else {",
                f'return StringUtil::Format("{self.name} has unknown discriminator value \'%s\'", discriminator.c_str());',
                "}",
            ]

        if self.one_of:
            lines.append("do {")
        for variant in variants:
            lines.extend([variant.activate(), f"error = {variant.name}->TryFromJSON(obj);", "if (error.empty()) {"])
            if self.one_of:
                lines.append("break;")
            lines.extend(["} else {", variant.reset(), "}"])
        if self.one_of:
            return lines + [
                f'return "{self.name} failed to parse, none of the oneOf candidates matched";',
                "} while (false);",
            ]
        missing = " && ".join(sorted(f"!({v.present()})" for v in variants))
        return lines + [
            f"if ({missing}) {{",
            f'return "{self.name} failed to parse, none of the anyOf candidates matched";',
            "}",
        ]

    def read_body(self):
        obj = self.schema
        if not isinstance(obj, ObjectProperty):
            body = self.read_value(obj, "value", "obj")
            if obj.nullable and not (isinstance(obj, PrimitiveProperty) and obj.primitive_type == "null"):
                return [
                    "if (obj.IsNull()) {",
                    "//! do nothing, property is explicitly nullable",
                    "} else " + body[0],
                    *body[1:],
                ]
            return body
        lines = self.read_composition()
        for key in self.refinements:
            prop = obj.properties[key]
            target = f"{member_name(key)}_refinement"
            source = f"{target}_val"
            lines.extend(
                [
                    f"auto {source} = obj.GetMember({json.dumps(key)});",
                    f"if ({source}.IsValid()) {{",
                    f"{self.cpp_type(prop)} {target};",
                    *self.read_value(prop, target, source),
                ]
            )
            if key in obj.required:
                lines.extend(["} else {", f'return "{self.name} required property \'{key}\' is missing";'])
            lines.append("}")
        for field in self.fields:
            lines.extend(self.read_field(field))
        if obj.additional_properties:
            lines.extend(
                self.read_map(obj.additional_properties, "obj", "additional_properties", False, obj.properties)
            )
        return lines

    def write_value(self, prop: Property, value: str, result: str) -> list[str]:
        if isinstance(prop, PrimitiveProperty):
            create = primitive_type(prop).create
            argument = "" if prop.primitive_type == "null" else value
            return [f"auto {result} = writer.{create}({argument});"]
        if isinstance(prop, SchemaReferenceProperty):
            op = "->" if self.is_pointer(prop) else "."
            return [f"auto {result} = {value}{op}ToJSON(writer);"]
        if isinstance(prop, ArrayProperty):
            item = f"{result}_item"
            return [
                f"auto {result} = writer.CreateArray();",
                f"for (const auto &{item} : {value}) {{",
                *self.write_value(prop.item_type, item, item + "_json"),
                f"{result}.Append({item}_json);",
                "}",
            ]
        if prop.additional_properties:
            key, item = f"{result}_key", f"{result}_value"
            return [
                f"auto {result} = writer.CreateObject();",
                f"for (const auto &[{key}, {item}] : {value}) {{",
                *self.write_value(prop.additional_properties, item, item + "_json"),
                f"{result}.Add({key}, {item}_json);",
                "}",
            ]
        return [
            f"auto {result}_doc = JSONDocument::Parse({value}.c_str(), {value}.size());",
            f"auto {result} = writer.CreateCopy({result}_doc->GetRoot());",
        ]

    def write_field(self, field: Field):
        member = field.member
        value = member.name
        result = f"{value}_json"
        lines = [f"// Serialize: {field.key}"]
        if member.guarded:
            lines.append(f"if ({member.present()}) {{")
        if member.wrapped:
            value = f"{value}_value"
            lines.append(f"auto &{value} = *{member.name};")
        lines.extend(self.write_value(member.schema, value, result))
        lines.append(f"obj.Add({json.dumps(field.key)}, {result});")
        if member.guarded:
            if field.required:
                lines.extend(["} else {", f"obj.Add({json.dumps(field.key)}, writer.CreateNull());"])
            lines.append("}")
        return lines + [""]

    def write_variants(self, variants, populate):
        lines = []
        for index, variant in enumerate(variants):
            lines.append(f"{'else if' if index else 'if'} ({variant.present()}) {{")
            if not populate:
                lines.append(f"return {variant.name}->ToJSON(writer);")
            elif object_like(variant.schema, self.spec):
                lines.append(f"{variant.name}->PopulateJSON(writer, obj);")
            else:
                lines.extend(
                    [
                        f"(void){variant.name}->ToJSON(writer);",
                        'throw InternalException("PopulateJSON requires an object-like JSON value");',
                    ]
                )
            lines.append("}")
        return lines

    def populate_body(self):
        variants = self.one_of or self.any_of
        lines = self.write_variants(variants, populate=True)
        if self.one_of:
            return lines
        if variants and (self.fields or self.schema.additional_properties):
            lines.append("")
        for base in self.all_of:
            op = "->" if base.pointer else "."
            lines.extend(
                [f"// Serialize base class: {base.schema.ref}", f"{base.name}{op}PopulateJSON(writer, obj);", ""]
            )
        for field in self.fields:
            lines.extend(self.write_field(field))
        if self.schema.additional_properties:
            lines.extend(
                [
                    "// Serialize additional properties",
                    "for (const auto &[key, value] : additional_properties) {",
                    *self.write_value(self.schema.additional_properties, "value", "value_json"),
                    "obj.Add(key, value_json);",
                    "}",
                    "",
                ]
            )
        return lines

    def to_json_body(self):
        if not isinstance(self.schema, ObjectProperty):
            return [*self.write_value(self.schema, "value", "result"), "return result;"]
        if self.supports_json_object_population():
            return ["auto obj = writer.CreateObject();", "PopulateJSON(writer, obj);", "return obj;"]

        variants = self.one_of or self.any_of
        primitive_union = all(isinstance(self.spec.parsed_schemas[v.schema.ref], PrimitiveProperty) for v in variants)
        if primitive_union:
            # Serialize overlapping numeric views at their widest precision.
            def priority(member):
                prop = self.spec.parsed_schemas[member.schema.ref]
                if prop.primitive_type in ("integer", "number"):
                    return 2 if prop.format in ("int64", "double") else 1
                return 0

            variants = sorted(variants, key=priority, reverse=True)
        lines = self.write_variants(variants, populate=False)
        if primitive_union:
            return lines + ["// No variant is active - return null", "return writer.CreateNull();"]
        return lines + ["// No variant is active - return empty object", "return writer.CreateObject();"]

    def write_source(self, parents=()):
        name = "::".join((*parents, self.name))
        lines = [f"{name}::{self.name}() {{}}"]
        for child in self.nested:
            lines.extend(child.write_source((*parents, self.name)))
        lines.extend(
            [
                "",
                f"{name} {name}::FromJSON(JSONValue obj) {{",
                f"{self.name} res;",
                "auto error = res.TryFromJSON(obj);",
                "if (!error.empty()) {",
                "throw InvalidInputException(error);",
                "}",
                "return res;",
                "}",
                "",
                f"{name} {name}::Copy() const {{",
                f"{self.name} res;",
            ]
        )
        for member in self.members:
            lines.extend(self.copy_member(member))
        lines.extend(
            [
                "return res;",
                "}",
                "",
                f"string {name}::TryFromJSON(JSONValue obj) {{",
                "string error;",
                *self.read_body(),
                'return "";',
                "}",
                "",
            ]
        )
        if self.supports_json_object_population():
            lines.extend(
                [
                    f"void {name}::PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const {{",
                    *self.populate_body(),
                    "}",
                    "",
                ]
            )
        return lines + [f"JSONMutableValue {name}::ToJSON(JSONWriter &writer) const {{", *self.to_json_body(), "}"]


def generate(spec: OpenAPISpec, source_root: Path = SOURCE_ROOT):
    headers = source_root / "include/rest_catalog/objects"
    sources = source_root / "rest_catalog/objects"
    files = {headers / "json_utils.hpp": JSON_UTILS_HEADER}
    includes = ["", "// This file is automatically generated and contains all REST API object headers", ""]
    sources_list = []

    for name in spec.schemas:
        cls = CPPClass(name, spec)
        stem = to_snake_case(name)
        refs = sorted(cls.refs & spec.schemas.keys())
        files[headers / f"{stem}.hpp"] = HEADER_FORMAT.format(
            ADDITIONAL_HEADERS="\n".join(
                f'#include "rest_catalog/objects/{to_snake_case(ref)}.hpp"'
                for ref in refs
                if ref not in spec.recursive_schemas
            ),
            FORWARD_DECLARATIONS="\n".join(f"class {ref};" for ref in refs if ref in spec.recursive_schemas),
            CLASS_DECLARATION="\n".join(cls.write_header()),
        )
        files[sources / f"{stem}.cpp"] = SOURCE_FORMAT.format(
            HEADER_NAME=stem, CLASS_DEFINITION="\n".join(cls.write_source())
        )
        includes.append(f'#include "rest_catalog/objects/{stem}.hpp"')
        sources_list.append(f"{stem}.cpp")

    files[headers / "list.hpp"] = "\n".join(includes) + "\n"
    files[sources / "CMakeLists.txt"] = CMAKE_LISTS_FORMAT.format(ALL_SOURCE_FILES="\n".join(sources_list))
    # Render the whole schema graph before replacing any checked-in output.
    for directory in (headers, sources):
        directory.mkdir(parents=True, exist_ok=True)
    for path, content in files.items():
        path.write_text(content, encoding="utf-8")


if __name__ == "__main__":
    generate(OpenAPISpec())
