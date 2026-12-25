# Local changes to `api.yaml`

The vendored spec comes from [Apache Iceberg at `fd2f3b6`](https://github.com/apache/iceberg/blob/fd2f3b6b02b5d02ebf64dc756c8e16116ecf6497/open-api/rest-catalog-open-api.yaml).
After updating it, reapply any changes below that are still missing.

## Primitive null values

Add `NullTypeValue`:

```yaml
NullTypeValue:
  type: null
  nullable: true
  example: null
```

Add it as the first variant of `PrimitiveTypeValue.oneOf`:

```yaml
- $ref: '#/components/schemas/NullTypeValue'
```

## Deprecated V1 table metadata

Keep the deprecated `TableMetadata.schema`, `TableMetadata.partition-spec`,
and `Snapshot.manifests` fields. Make `Snapshot.manifest-list` optional.

Keep `Snapshot.root-manifest`, `Snapshot.root-size-in-bytes`, and `Snapshot.key-id`
when the upstream schema lacks the V4 snapshot fields.

## Regeneration

```shell
make generate-rest-catalog-code
python3 -m pytest -q test/scripts/test_openapi_codegen.py
```
