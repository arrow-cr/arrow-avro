require "arrow-array"
require "arrow-file"
require "object-store"
require "snappy"
require "zstd"

require "./arrow/avro/schema"
require "./arrow/avro/snappy"
require "./arrow/avro/codec"
require "./arrow/avro/single_object"
require "./arrow/avro/ocf"
require "./arrow/avro/arrow"
require "./arrow/avro/format"

# Apache Arrow for Crystal namespace.
module Arrow
  # Apache Avro 1.11 codec, Object Container File (OCF) reader/writer,
  # and Apache Arrow streaming converter (`Arrow::File::Format` implementation).
  #
  # For Confluent Schema Registry wire-format support, also require
  # `"arrow-avro/schema_registry"`.
  #
  # ```
  # require "arrow-avro"
  #
  # pool = Arrow::MemoryPool.new
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  #   Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
  # ])
  # batch = Arrow::RecordBatch.new(schema, [
  #   Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  #   Arrow::Utf8ViewArray.from_nullable(["alice", nil], pool: pool),
  # ] of Arrow::ColumnArray)
  #
  # bytes = begin
  #   Arrow::Avro::AvroWriter.write_batches([batch], schema, codec: Arrow::Avro::OcfCodec::Snappy)
  # ensure
  #   batch.release
  # end
  #
  # reader = Arrow::Avro::AvroBatchReader.new(IO::Memory.new(bytes, writable: false), pool: pool)
  # batches = reader.read_all
  # begin
  #   batches.sum(&.row_count) # => 2
  # ensure
  #   batches.each(&.release)
  # end
  # ```
  module Avro
    # Current version of the `arrow-avro` shard.
    VERSION = "1.0.2"
  end
end
