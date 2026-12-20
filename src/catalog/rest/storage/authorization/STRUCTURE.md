# REST request authorization

Each implementation prepares credentials or headers for one configured authorization strategy. OAuth2 obtains and refreshes tokens, SigV4 signs requests, and the none strategy supports unauthenticated requests. Table-file secret selection has a separate lifetime.

[Implementation](oauth2.cpp)
