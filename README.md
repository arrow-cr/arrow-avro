# arrow-avro

Pure-Crystal Apache Avro 1.11 codec and Apache Arrow conversion (`Arrow::Avro`):

- `Arrow::Avro::Schema` & `Field`: Full Avro 1.11 schema parser/serializer with named types, aliases, defaults, and logical types
- `Arrow::Avro::BinaryEncoder` & `BinaryDecoder`: Zigzag varint binary codec with schema evolution/resolution and negative-block skipping
- `Arrow::Avro::SnappyCodec`: Pure-Crystal Snappy block codec with IEEE CRC32 validation
- `Arrow::Avro::OcfWriter` & `OcfReader`: Object Container File reader/writer (Null, Deflate, Snappy)
- `Arrow::Avro::WireCodec`, `InMemorySchemaRegistryClient`, `HttpSchemaRegistryClient`: Confluent Schema Registry wire format
- `Arrow::Avro::SchemaMapper`, `AvroBatchReader`, `AvroWriter`: Zero-leak off-GC `Arrow::RecordBatch` streaming conversion with projection pushdown and `ObjectStore` write support
- `Arrow::Avro::IcebergManifestListCodec` & `IcebergManifestCodec`: Apache Iceberg v2 binary Avro manifest codecs
