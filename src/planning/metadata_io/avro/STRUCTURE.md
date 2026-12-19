# Coordinating Avro scan workers

A planned Avro scan selects missing manifests, coordinates workers and publishes batches in physical order. The Avro file cursor, decoder and cache of completed records are shared with writers in storage/metadata/avro.

[Implementation](avro_scan.cpp)
