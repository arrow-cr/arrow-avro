# arrow-avro

Pure-Crystal Apache Avro 1.11 codec, Object Container File (OCF) reader/writer, opt-in Confluent Schema Registry client, and Apache Arrow streaming converter (`Arrow::Avro`), implementing the uniform `Arrow::File::Format` interface.

## Features

- **Uniform `Arrow::File::Format` integration:** `Arrow::Avro::Format` registers with `Arrow::File::Registry` (`.avro`), parses container metadata into `Arrow::Avro::FileMetadata`, configures encoding/decoding via `Arrow::Avro::WriterOptions`, and streams `Arrow::RecordBatch`es lazily through `Arrow::Avro::AvroBatchStream`.
- **Full Avro 1.11 schemas & logical types:** `Arrow::Avro::Schema` and `Arrow::Avro::Field` parse and serialize all primitive, complex, named, and recursive schemas with aliases, defaults, and logical types (`date`, `timestamp-millis`, `timestamp-micros`, `uuid`, `decimal`).
- **Binary codec & schema evolution:** `Arrow::Avro::BinaryEncoder` and `Arrow::Avro::BinaryDecoder` provide zigzag varint encoding, zero-allocation value skipping (including negative block counts), and full Avro 1.11 writer-to-reader schema resolution.
- **Object Container Files (OCF):** `Arrow::Avro::OcfWriter` and `Arrow::Avro::OcfReader` support `Null`, `Deflate` (Crystal stdlib `Compress::Deflate`), and `Snappy` (`Arrow::Avro::SnappyCodec`, wrapping pure-Crystal `compress-cr/snappy` with trailing IEEE CRC32 checksum validation).
- **Zero-leak Arrow streaming conversion:** `Arrow::Avro::ArrowSchemaMapper`, `Arrow::Avro::AvroWriter`, and `Arrow::Avro::AvroBatchReader` decode directly into off-GC `Arrow::AlignedBuffer`s with pointer-level projection pushdown and `ObjectStore` write support.
- **Opt-in Confluent Schema Registry wire codec:** Load `require "arrow-avro/schema_registry"` for `Arrow::Avro::WireCodec`, `Arrow::Avro::InMemorySchemaRegistryClient`, and `Arrow::Avro::HttpSchemaRegistryClient` without pulling `http/client` into the default core require.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-avro:
    github: arrow-cr/arrow-avro
    version: ~> 1.0.0
```

## Quick Example

```crystal
require "arrow-avro"

pool = Arrow::MemoryPool.new
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
  Arrow::Field.new("score", Arrow::DataType.float64, nullable: true),
])

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
  Arrow::Utf8ViewArray.from_nullable(["alice", "bob", nil], pool: pool),
  Arrow::Float64Array.from_nullable([98.5, nil, 87.0], pool: pool),
] of Arrow::ColumnArray)

opts = Arrow::Avro::WriterOptions.new(
  codec: Arrow::Avro::OcfCodec::Snappy,
  block_rows: 1024,
  batch_size: 1024,
)
format = Arrow::Avro::Format.new(opts)

io = IO::Memory.new
begin
  format.write_batches(io, schema, [batch])
ensure
  batch.release
end

bytes = io.to_slice
meta = format.read_metadata(IO::Memory.new(bytes, writable: false))
puts "Codec: #{meta.codec}, rows: #{meta.row_count}, blocks: #{meta.block_count}"

read_opts = Arrow::File::ReadOptions.new(projection: [0, 1], pool: pool)
batches = format.read_all(IO::Memory.new(bytes, writable: false), read_opts)
begin
  batches.each do |rb|
    puts "Read #{rb.row_count} rows, columns: #{rb.schema.column_names}"
  end
ensure
  batches.each(&.release)
end
```

### Opt-in Confluent Schema Registry

```crystal
require "arrow-avro/schema_registry"

client = Arrow::Avro::InMemorySchemaRegistryClient.new
schema = Arrow::Avro::Schema.record("Event", [
  Arrow::Avro::Field.new("id", Arrow::Avro::Schema.long),
  Arrow::Avro::Field.new("kind", Arrow::Avro::Schema.string),
])

record = {"id" => 42_i64.as(Arrow::Avro::Value), "kind" => "signup".as(Arrow::Avro::Value)}
wire = Arrow::Avro::WireCodec.encode_for_subject(client, "events-value", schema, record)
schema_id, decoded = Arrow::Avro::WireCodec.decode(wire, client)
puts "Schema ##{schema_id}: #{decoded}"
```

## Testing

```bash
crystal spec
```

## License

MIT
