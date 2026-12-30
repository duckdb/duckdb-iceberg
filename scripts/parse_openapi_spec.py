"""Read the OpenAPI component schemas used by the Iceberg REST object generator."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml


API_SPEC_PATH = Path(__file__).with_name("api.yaml")
SCHEMA_PREFIX = "#/components/schemas/"


@dataclass
class Property:
    nullable: Optional[bool] = field(default=None, init=False)
    default: object = field(default=None, init=False)


@dataclass
class PrimitiveProperty(Property):
    primitive_type: str
    format: Optional[str] = None
    const: object = None


@dataclass
class SchemaReferenceProperty(Property):
    ref: str


@dataclass
class ArrayProperty(Property):
    item_type: Property


@dataclass
class ObjectProperty(Property):
    properties: dict[str, Property] = field(default_factory=dict)
    required: list[str] = field(default_factory=list)
    additional_properties: Optional[Property] = None
    all_of: list[SchemaReferenceProperty] = field(default_factory=list)
    one_of: list[SchemaReferenceProperty] = field(default_factory=list)
    any_of: list[SchemaReferenceProperty] = field(default_factory=list)
    discriminator: Optional[dict] = None

    def is_raw_object(self):
        return not (self.properties or self.additional_properties or self.all_of or self.one_of or self.any_of)

    def is_string_map(self):
        value = self.additional_properties
        return (
            not (self.properties or self.all_of or self.one_of or self.any_of)
            and isinstance(value, PrimitiveProperty)
            and value.primitive_type == "string"
        )


def reference_name(ref):
    if not ref.startswith(SCHEMA_PREFIX):
        raise ValueError(f"Expected a local component schema reference, got {ref!r}")
    return ref[len(SCHEMA_PREFIX) :]


def value_references(schema):
    """Find value types, excluding direct allOf bases and non-schema annotations."""
    if "$ref" in schema:
        yield reference_name(schema["$ref"])
    children = list(schema.get("properties", {}).values())
    children.extend(schema.get("oneOf", []))
    children.extend(schema.get("anyOf", []))
    children.extend(part for part in schema.get("allOf", []) if "$ref" not in part)
    for key in ("additionalProperties", "items"):
        if isinstance(schema.get(key), dict):
            children.append(schema[key])
    for child in children:
        yield from value_references(child)


def normalize_discriminators(schemas):
    """Represent a discriminator base used as a value as a union of its concrete children."""
    used_as_values = {ref for schema in schemas.values() for ref in value_references(schema)}
    for name, schema in schemas.items():
        mapping = schema.get("discriminator", {}).get("mapping", {})
        if not mapping or name not in used_as_values or "oneOf" in schema or "anyOf" in schema:
            continue

        # A union cannot also be a member of each variant. Move the base fields
        # into the mapped children, keeping each child's own const refinements.
        properties = schema.pop("properties", {})
        required = schema.pop("required", [])
        for ref in mapping.values():
            child = schemas[reference_name(ref)]
            bases = [part for part in child.pop("allOf", []) if part.get("$ref") != SCHEMA_PREFIX + name]
            if bases:
                child["allOf"] = bases
            fields = child.setdefault("properties", {})
            for key, value in properties.items():
                fields.setdefault(key, value)
            child_required = child.setdefault("required", [])
            child_required.extend(key for key in required if key not in child_required)
        schema["oneOf"] = [{"$ref": ref} for ref in mapping.values()]


def null_only(schema: dict) -> bool:
    # PyYAML reads the vendored, unquoted 'type: null' as None.
    return (
        schema.get("type", "") in (None, "null", ["null"])
        or ("const" in schema and schema["const"] is None)
        or schema.get("enum") == [None]
    )


def normalize_nullability(schema: dict, openapi_31: bool):
    """Return the non-null shape and the explicit nullability of this value."""
    nullable = schema.get("nullable")
    kind = schema.get("type")
    if isinstance(kind, list):
        if not openapi_31:
            raise ValueError("Type arrays require OpenAPI 3.1")
        types = [t for t in kind if t != "null"]
        if len(types) > 1 or not kind:
            raise ValueError(f"Unsupported type union {kind!r}")
        if "null" in kind:
            nullable = True
        schema = {**schema, "type": types[0] if types else "null"}

    if not openapi_31:
        return schema, nullable
    if null_only(schema):
        return {**schema, "type": "null"}, True
    if None in schema.get("enum", []):
        nullable = True
    for key in ("oneOf", "anyOf"):
        items = schema.get(key, [])
        alternatives = [item for item in items if not null_only(item)]
        if len(alternatives) == len(items):
            continue
        if not alternatives:
            return {"type": "null"}, True
        if len(alternatives) == 1 and "allOf" not in schema:
            # Preserve outer annotations such as the namespace properties default.
            siblings = {k: v for k, v in schema.items() if k != key}
            shape, _ = normalize_nullability({**alternatives[0], **siblings}, openapi_31)
            return shape, True
        return {**schema, key: alternatives}, True
    return schema, nullable


class OpenAPISpec:
    def __init__(self, path=API_SPEC_PATH):
        with Path(path).open(encoding="utf-8") as stream:
            spec = yaml.safe_load(stream)
        version = spec.get("openapi", "3.0.0").split(".")
        self.openapi_31 = tuple(map(int, version[:2])) >= (3, 1)
        self.schemas = spec["components"]["schemas"]
        normalize_discriminators(self.schemas)

        self.parsed_schemas: dict[str, Property] = {}
        self.recursive_schemas: set[str] = set()
        self._visiting: set[str] = set()
        self._object_count = 0
        self._inline_count = 0
        for name in self.schemas:
            self._parse_schema(name)

    def _parse_schema(self, name: str) -> None:
        if name in self._visiting:
            # These back edges break include cycles and need unique_ptr storage.
            self.recursive_schemas.add(name)
        elif name not in self.parsed_schemas:
            if name not in self.schemas:
                raise ValueError(f"Unknown schema reference {name!r}")
            self._visiting.add(name)
            try:
                self.parsed_schemas[name] = self._parse(self.schemas[name], name)
            except ValueError as error:
                raise ValueError(f"In schema {name}: {error}") from error
            finally:
                self._visiting.remove(name)

    def _register_inline(self, prop: Property, name: str) -> SchemaReferenceProperty:
        while name in self.schemas or name in self.parsed_schemas:
            self._inline_count += 1
            name = f"{name}{self._inline_count}"
        self.parsed_schemas[name] = prop
        ref = SchemaReferenceProperty(name)
        ref.nullable = prop.nullable
        ref.default = prop.default
        return ref

    def _variant(self, schema, owner, composition, index):
        prop = self._parse(schema)
        if isinstance(prop, SchemaReferenceProperty):
            return prop
        self._inline_count += 1
        name = f"{owner}{composition}{index}" if owner else f"InlineSchema{self._inline_count}"
        return self._register_inline(prop, name)

    def _parse_object(self, schema: dict, owner: Optional[str]) -> ObjectProperty:
        obj = ObjectProperty(required=schema.get("required", []), discriminator=schema.get("discriminator"))
        additional = schema.get("additionalProperties")
        if isinstance(additional, dict):
            obj.additional_properties = self._parse(additional)
        elif additional is True:
            raise ValueError("Untyped additionalProperties are unsupported")
        obj.properties = {key: self._parse(value) for key, value in schema.get("properties", {}).items()}

        # Empty Iceberg tables may have an explicit null current snapshot ID.
        if owner == "TableMetadata" and "current-snapshot-id" in obj.properties:
            obj.properties["current-snapshot-id"].nullable = True

        for key, destination in (("allOf", obj.all_of), ("oneOf", obj.one_of), ("anyOf", obj.any_of)):
            for index, item in enumerate(schema.get(key, []), start=1):
                destination.append(self._variant(item, owner, key[0].upper() + key[1:], index))
        return obj

    def _parse(self, schema: dict, owner: Optional[str] = None) -> Property:
        schema, nullable = normalize_nullability(schema, self.openapi_31)
        kind = schema.get("type", "object")
        compositions = [key for key in ("allOf", "oneOf", "anyOf") if key in schema]
        if len(compositions) > 1 or (compositions and kind != "object"):
            raise ValueError(f"Unsupported composition {compositions} with type {kind!r}")

        if "$ref" in schema:
            if owner:
                raise ValueError("Named aliases of component schemas are unsupported")
            name = reference_name(schema["$ref"])
            self._parse_schema(name)
            prop = SchemaReferenceProperty(name)
            if nullable is None:
                if name in self.parsed_schemas:
                    nullable = self.parsed_schemas[name].nullable
                else:
                    _, nullable = normalize_nullability(self.schemas[name], self.openapi_31)
        elif kind == "object":
            prop = self._parse_object(schema, owner)
        elif kind in ("array", "list"):
            prop = ArrayProperty(self._parse(schema["items"]))
        elif kind in (None, "null", "string", "integer", "number", "boolean"):
            prop = PrimitiveProperty(kind or "null", schema.get("format"), schema.get("const"))
        else:
            raise ValueError(f"Unsupported property type {kind!r}")

        prop.nullable = nullable
        prop.default = schema.get("default")
        if owner or not isinstance(prop, ObjectProperty) or prop.is_raw_object() or prop.is_string_map():
            return prop
        if len(prop.all_of) == 1 and not (prop.properties or prop.additional_properties or prop.one_of or prop.any_of):
            ref = prop.all_of[0]
            if nullable is not None:
                ref.nullable = nullable
            if prop.default is not None:
                ref.default = prop.default
            return ref
        # Keep the established nested C++ names (e.g. Schema::Object1).
        self._object_count += 1
        return self._register_inline(prop, f"Object{self._object_count}")


if __name__ == "__main__":
    OpenAPISpec()
