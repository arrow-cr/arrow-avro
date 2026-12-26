# arrow-avro

Pure-Crystal Apache Avro 1.11 codec, Object Container File (OCF) reader/writer, opt-in Confluent Schema Registry client, and Apache Arrow streaming converter (`Arrow::Avro`), implementing the uniform `Arrow::File::Format` interface.

## Features

- **Uniform `Arrow::File::Format` integration:** `Arrow::Avro::Format` registers with `Arrow::File::Registry` (`.avro`), parses container metadata into `Arrow::Avro::FileMetadata`, configures encoding/decoding via `Arrow::Avro::WriterOptions`, and streams `Arrow::RecordBatch`es lazily through `Arrow::Avro::AvroBatchStream`.
- **Full Avro 1.11 schemas & logical types:** `Arrow::Avro::Schema` and `Arrow::Avro::Field` parse and serialize all primitive, complex, named, and recursive schemas with aliases, defaults, and logical types (`date`, `time-*`, `timestamp-*`, `local-timestamp-*`, `duration`, `uuid`, and `decimal` on `bytes` and `fixed`). `Schema#canonical_form` and `Schema#fingerprint` give the Parsing Canonical Form and its CRC-64-AVRO fingerprint.
- **Binary codec & schema evolution:** `Arrow::Avro::BinaryEncoder` and `Arrow::Avro::BinaryDecoder` provide zigzag varint encoding, zero-allocation value skipping (including negative block counts), and full Avro 1.11 writer-to-reader schema resolution.
- **Object Container Files (OCF):** `Arrow::Avro::OcfWriter` and `Arrow::Avro::OcfReader` support every codec of the specification: `Null`, `Deflate`, `Snappy`, `Zstandard`, `Bzip2`, and `Xz`. Snappy, bzip2, and xz are written in Crystal; deflate uses the libz of Crystal's standard library, and zstandard needs libzstd. Files of Avro 1.2 can be read too.
- **Single-object encoding:** `Arrow::Avro::SingleObject` writes and reads messages that start with the fingerprint of their schema, and `SingleObject::SchemaStore` finds that schema.
- **Zero-leak Arrow streaming conversion:** `Arrow::Avro::ArrowSchemaMapper`, `Arrow::Avro::AvroWriter`, and `Arrow::Avro::AvroBatchReader` decode directly into off-GC `Arrow::AlignedBuffer`s, nested columns included, with projection pushdown and `ObjectStore` write support.
- **Opt-in Confluent Schema Registry:** Load `require "arrow-avro/schema_registry"` for `Arrow::Avro::WireCodec`, `Arrow::Avro::InMemorySchemaRegistryClient`, and `Arrow::Avro::HttpSchemaRegistryClient` without pulling `http/client` into the default core require. The HTTP client supports basic authentication, several registry URLs, schema references, caching, and retries.

## Arrow types

| Avro | Arrow |
| --- | --- |
| `null`, `boolean`, `int`, `long`, `float`, `double` | `Null`, `Boolean`, `Int32`, `Int64`, `Float32`, `Float64` |
| `string`, `bytes`, `fixed` | `Utf8View`, `BinaryView`, `FixedSizeBinary` |
| `enum` | `Utf8View`, or a `Dictionary` with `enums_as_dictionary` |
| `record`, `array`, `map` | `Struct`, `List`, `Map` |
| `array` with `logicalType: map` | `Map` whose keys are not strings |
| `union` of `null` and one type | that type, nullable |
| `union` of up to 128 other types | dense `Union`, whose type ids are the positions of the types, or JSON text with `unions_as_json` |
| records that contain themselves | JSON text in `Utf8View` |
| `date` | `Date32` |
| `time-millis`, `time-micros` | `Time32(Millisecond)`, `Time64(Microsecond)` |
| `decimal` of up to 38 and 76 digits | `Decimal128`, `Decimal256` |
| `uuid` on `string` or `fixed` | `FixedSizeBinary(16)`, or `Utf8View` for `string` with `uuids_as_text` |
| `timestamp-millis`, `-micros`, `-nanos` | `Timestamp` in UTC |
| `local-timestamp-millis`, `-micros`, `-nanos` | `Timestamp` without a timezone |
| `duration` | `Interval(MonthDayNano)` |

Writing uses the same table in the other direction. In addition:

- A `Duration` is written as a `long` whose `logicalType` is `arrow.duration-<unit>`, which other readers see as a plain `long`. `Time64(Nanosecond)` becomes `arrow.time-nanos` in the same way.
- `Float16` is written as `float`, `Decimal32` and `Decimal64` as `decimal`, `Date64` as `date`, `Time32(Second)` as `time-millis`, `ListView` and `FixedSizeList` as `array`, and `RunEndEncoded` and `Dictionary` as the type of their values.
- UUID columns carry the field metadata `ARROW:extension:name: arrow.uuid` and `avro.logicalType: uuid`. They are written as `uuid` on `fixed`.
- A dictionary read from an enum keeps the enum in the field metadata `avro.enum`, and is written as that enum again.
- A union that Avro does not allow raises `SchemaError`. Examples are two members of the same Avro type and a union inside a union.
- Timestamps in seconds are written in microseconds.
- Column names that Avro does not allow are altered, and the name before that is kept in the property `arrow-field-name`.
- A file whose schema is not a record has a single column, `value`.

Version 1.0.0 wrote timestamps without a timezone as `timestamp-*`, which means UTC. Those files now read as UTC timestamps. New files use `local-timestamp-*`.

### Text instead of the Arrow types above

Version 1.0.0 also returned `time-*` as plain integers, `uuid` and unions as text, `fixed` as `BinaryView`, and refused decimals of more than 38 digits. `uuids_as_text: true` and `unions_as_json: true` keep the text for UUIDs and unions. Both are options of `WriterOptions` and `AvroBatchReader`, like `enums_as_dictionary`.

### Nested columns as JSON

Version 1.0.0 returned arrays, maps, and records as JSON text. Pass `nested_as_json: true` to keep that:

```crystal
options = Arrow::Avro::WriterOptions.new(nested_as_json: true)
format = Arrow::Avro::Format.new(options)

reader = Arrow::Avro::AvroBatchReader.new(io, nested_as_json: true)
```

### Schema evolution

`BinaryDecoder.decode`, `OcfReader`, `SingleObject.decode`, and `WireCodec.decode` take a reader schema and resolve to it like Avro Java, with these differences:

- The unqualified names of records must match, or an alias, as the specification demands. Java also accepts records with other names, and does not apply the aliases of fields if the namespaces differ.
- Resolution does not convert values between logical types. Schemas whose numbers count in another unit (`timestamp-millis` and `timestamp-micros`) and decimals of another scale raise `ResolutionError`, where Java returns the number as it was written.

`AvroBatchReader` returns columns in the schema of the file.

### Compression level

Deflate uses level 1 by default. zlib's own default, 6, took about three times as long on a table of numbers and short strings and made it 2% smaller. Set another level with `compression_level`, 0 to 9 for deflate and 1 to 22 for zstandard, whose default is 3:

```crystal
options = Arrow::Avro::WriterOptions.new(codec: Arrow::Avro::OcfCodec::Deflate, compression_level: 6)
```

## Limits

- Malformed input raises `Arrow::Avro::CodecError` or `Arrow::Avro::SchemaError`. This includes booleans other than 0 and 1 and strings that are not UTF-8. Values nested deeper than `BinaryDecoder::MAX_DEPTH` (2,000 levels) and values with more than `BinaryDecoder::MAX_ZERO_WIDTH_ITEMS` items that occupy no bytes are treated as malformed.
- A block that takes more than 1 GiB once decompressed is rejected. Change the limit with `max_block_size`.
- A batch ends early after 32 MiB of Avro data, so it can have fewer rows than `batch_size`.
- Items of arrays that take no bytes in the file, such as nulls and empty records, and wide `fixed` values that a block repeats are limited too, so that a small file cannot ask for much memory. So is the text of values read as JSON, and long enum symbols are kept once per column and batch. A `fixed` of more than 64 KiB is read as `BinaryView`.
- Nested types deeper than 100 levels are read as JSON text, and a schema may lead to at most 100,000 columns.
- A custom Avro schema with a coarser unit than the Arrow column, or with another decimal scale, raises `SchemaError`.
- Avro has no decimals with more decimal places than digits. Arrow columns of such a type are written with as many digits as places. A negative scale raises `SchemaError`.
- An Avro `duration` counts in milliseconds and cannot be negative. Intervals that do not fit raise `CodecError`.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-avro:
    github: arrow-cr/arrow-avro
    version: ~> 1.0.0
```

The `zstandard` codec links libzstd: `brew install zstd`, or `apt-get install libzstd-dev`.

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

`HttpSchemaRegistryClient` talks to a registry over HTTP. It tries the given URLs in turn and repeats a request after connection errors, 408, 429, and 5xx responses:

```crystal
client = Arrow::Avro::HttpSchemaRegistryClient.new(
  "https://registry-1.example.com,https://registry-2.example.com",
  username: ENV["REGISTRY_USER"],
  password: ENV["REGISTRY_PASSWORD"],
  max_retries: 5,
)
```

Failures raise `Arrow::Avro::SchemaRegistryError`, with the HTTP status in `#status_code` and the code of the registry in `#error_code`.

## Testing

```bash
crystal spec
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT
