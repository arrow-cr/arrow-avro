require "querious-columnar"
require "querious-engine"
require "object-store"
require "./querious/avro/schema"
require "./querious/avro/snappy"
require "./querious/avro/codec"
require "./querious/avro/ocf"
require "./querious/avro/schema_registry"
require "./querious/avro/arrow"
require "./querious/avro/table_provider"
require "./querious/avro/iceberg_manifest"

module Querious
  module Avro
    VERSION = "0.1.0"
  end

  class Session
    def register_avro(name : String, uri : String) : Avro::AvroTableProvider
      store, path = @object_stores.resolve(uri)
      tbl = Avro::AvroTableProvider.new(store, path)
      register_table(name, tbl)
      tbl
    end

    def write_avro(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      codec : Avro::OcfCodec = Avro::OcfCodec::Deflate,
      block_rows : Int32 = 4096,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      stream = execute_stream(plan)
      rows = 0_i64
      store.open_write(path) do |io|
        writer = Avro::AvroWriter.new(io, stream.schema, codec: codec, block_rows: block_rows)
        begin
          stream.each_batch do |batch|
            begin
              rows += writer.write_batch(batch)
            ensure
              batch.release
            end
          end
        ensure
          writer.close
        end
      end
      rows
    end
  end
end
