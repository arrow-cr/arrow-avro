require "arrow-file"
require "./arrow"

module Arrow
  module Avro
    # Parsed Avro OCF file metadata implementing `Arrow::File::Metadata`.
    struct FileMetadata
      include Arrow::File::Metadata

      getter schema : Arrow::Schema
      getter avro_schema : Schema
      getter codec : OcfCodec
      getter row_count : Int64
      getter block_count : Int32
      getter metadata : Hash(::String, Bytes)

      def initialize(
        @schema : Arrow::Schema,
        @avro_schema : Schema,
        @codec : OcfCodec,
        @row_count : Int64,
        @block_count : Int32,
        @metadata : Hash(::String, Bytes) = {} of ::String => Bytes,
      )
      end

      def row_group_count : Int32
        @block_count
      end
    end

    # `Arrow::File::Format` implementation for Apache Avro Object Container Files (`.avro`).
    class Format
      include Arrow::File::Format

      getter codec : OcfCodec
      getter block_rows : Int32
      getter batch_size : Int32

      def initialize(
        @codec : OcfCodec = OcfCodec::Deflate,
        @block_rows : Int32 = 4096,
        @batch_size : Int32 = 8192,
      )
      end

      def name : ::String
        "avro"
      end

      def file_extensions : ::Array(::String)
        [".avro"]
      end

      def read_metadata(io : IO) : FileMetadata
        reader = OcfReader.new(io)
        arrow_schema = ArrowSchemaMapper.to_arrow(reader.schema)
        blocks, rows = reader.count_blocks_and_rows
        FileMetadata.new(
          schema: arrow_schema,
          avro_schema: reader.schema,
          codec: reader.codec,
          row_count: rows,
          block_count: blocks,
          metadata: reader.metadata,
        )
      end

      def open_stream(io : IO, options : Arrow::File::ReadOptions) : Arrow::BatchStream
        options.cancellation.try(&.check!)
        options.metrics.try(&.record_files_total)

        reader = AvroBatchReader.new(
          io,
          pool: options.pool,
          projection: options.projection,
          batch_size: @batch_size,
        )

        if options.predicates.any?(&.kind.always_false?)
          options.metrics.try(&.record_files_pruned)
          return Arrow::EmptyBatchStream.new(reader.output_schema)
        end

        options.metrics.try(&.record_files_read)

        if (lim = options.limit) && lim <= 0_i64
          return Arrow::EmptyBatchStream.new(reader.output_schema)
        end

        AvroBatchStream.new(
          reader,
          limit: options.limit,
          cancellation: options.cancellation,
          metrics: options.metrics,
        )
      end

      def write_batches(io : IO, schema : Arrow::Schema, batches : ::Array(Arrow::RecordBatch)) : Nil
        writer = AvroWriter.new(io, schema, codec: @codec, block_rows: @block_rows)
        begin
          batches.each { |b| writer.write_batch(b) }
        ensure
          writer.close
        end
      end

      def write_stream(io : IO, stream : Arrow::BatchStream) : Int64
        writer = AvroWriter.new(io, stream.schema, codec: @codec, block_rows: @block_rows)
        total_rows = 0_i64
        begin
          stream.each_batch do |batch|
            begin
              total_rows += writer.write_batch(batch)
            ensure
              batch.release
            end
          end
          total_rows
        ensure
          writer.close
        end
      end
    end
  end
end
