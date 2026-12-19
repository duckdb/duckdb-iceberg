# Binding manifest lists

The complete scan loads descriptors and drains their manifest reads for callers that need entries. Binding an individual entry resolves inherited row IDs in physical order, including advancement across masked rows. Descriptor-only reads are available from the storage reader.

[Implementation](bound_iceberg_manifest_list_entry.cpp)
