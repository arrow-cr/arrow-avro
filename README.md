# querious-avro

Pure-Crystal Apache Avro 1.11 binary codec, Object Container File (OCF) reader/writer, Confluent Schema Registry wire framing, Arrow `RecordBatch` conversion, `AvroTableProvider`, and Apache Iceberg v2 binary manifest codecs for Querious.

## Features

- **Avro 1.11 Schema & Binary Codec:** Full JSON schema parser/serializer (`null`, `boolean`, `int`, `long`, `float`, `double`, `bytes`, `string`, `fixed`, `enum`, `array`, `map`, `union`, `record`) with logical types (`date`, `timestamp-millis`, `timestamp-micros`, `uuid`, `decimal`), zigzag varints, block-framed arrays/maps (including negative block counts with byte sizes), and full writer-to-reader schema resolution/evolution.
- **Object Container File (OCF):** Spec-compliant `Obj\x01` container reader/writer with `null`, `deflate`, and pure-Crystal `snappy` (with trailing big-endian IEEE CRC32 checksum) codecs.
- **Confluent Schema Registry Wire Format:** `0x00` magic + 4-byte big-endian schema ID framing (`WireCodec`) with pluggable `SchemaRegistryClient` (`InMemorySchemaRegistryClient` and `HttpSchemaRegistryClient`).
- **Arrow `RecordBatch` & `AvroTableProvider`:** Zero-leak `MemoryPool` integration, true projection pushdown (skipping unprojected fields directly on the binary stream), single-file and directory-prefix scans over any `ObjectStore`, and `Session#register_avro` / `Session#write_avro`.
- **Apache Iceberg v2 Binary Manifests:** Spec-compliant `IcebergManifestListCodec` (`manifest_file`) and `IcebergManifestCodec` (`manifest_entry`) Avro OCF codecs.

## Installation

```yaml
dependencies:
  querious-avro:
    github: querious-cr/avro
    branch: main
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
