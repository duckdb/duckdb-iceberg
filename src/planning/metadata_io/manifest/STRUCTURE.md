# Streaming manifest entries

Each worker obtains an Avro chunk, decodes it through the storage reader and publishes entries to the owning scan. Preserve physical batch order when multiple workers read the same file.

[Implementation](iceberg_manifest_reader.cpp)
