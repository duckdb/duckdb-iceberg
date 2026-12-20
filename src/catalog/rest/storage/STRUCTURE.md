# REST credentials and authorization

This code obtains credentials and supplies DuckDB secrets for table access. The authorization child implements each request authentication strategy. File readers receive the selected secret through the storage read path.

- [authorization/](authorization/STRUCTURE.md) — None, OAuth2 and SigV4 authentication.
