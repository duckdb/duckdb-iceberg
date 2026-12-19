# REST catalog backend

This backend translates catalog operations into HTTP requests, handles server-side scan planning and verifies REST commits. Load-response caches track protocol details such as ETags. The generated request and response classes live in the [REST object tree](../../rest_catalog/STRUCTURE.md).

- [api/](api/STRUCTURE.md) — REST API client.
- [storage/](storage/STRUCTURE.md) — REST credentials and authorization.
