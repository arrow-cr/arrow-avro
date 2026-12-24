require "arrow-file"
require "./arrow"

module Arrow
  module Avro
    # Writer and reader batching options for `Arrow::Avro::Format`.
    struct WriterOptions
      getter codec : OcfCodec
      getter block_rows : Int32
      getter batch_size : Int32

      def initialize(
        @codec : OcfCodec = OcfCodec::Null,
        @block_rows : Int32 = 4096,
        @batch_size : Int32 = 4096,
      )
        raise ArgumentError.new("block_rows must be > 0") if @block_rows <= 0
        raise ArgumentError.new("batch_size must be > 0") if @batch_size <= 0
      end
    end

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
    #
    # ```
    # format = Arrow::Avro::Format.new(codec: Arrow::Avro::OcfCodec::Snappy)
    # io = IO::Memory.new
    # format.write_batches(io, schema, [batch])
    #
    # bytes = io.to_slice
    # meta = format.read_metadata(IO::Memory.new(bytes, writable: false))
    # batches = format.read_all(
    #   IO::Memory.new(bytes, writable: false),
    #   Arrow::File::ReadOptions.new(projection: [0], limit: 10_i64),
    # )
    # begin
    #   batches.sum(&.row_count)
    # ensure
    #   batches.each(&.release)
    # end
    # ```
    class Format
      include Arrow::File::Format

      getter writer_options : WriterOptions

      def initialize(@writer_options : WriterOptions = WriterOptions.new)
      end

      def initialize(
        *,
        codec : OcfCodec,
        block_rows : Int32 = 4096,
        batch_size : Int32 = 4096,
      )
        @writer_options = WriterOptions.new(codec: codec, block_rows: block_rows, batch_size: batch_size)
      end

      def codec : OcfCodec
        @writer_options.codec
      end

      def block_rows : Int32
        @writer_options.block_rows
      end

      def batch_size : Int32
        @writer_options.batch_size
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

        reader = AvroBatchReader.new(
          io,
          pool: options.pool,
          projection: options.projection,
          batch_size: @writer_options.batch_size,
        )

        if empty = preflight_stream(reader.full_schema, options)
          return empty
        end

        options.metrics.try(&.record_files_read)

        inner = AvroBatchStream.new(reader, metrics: options.metrics)
        Arrow::File::LimitedBatchStream.new(
          inner,
          limit: options.limit,
          cancellation: options.cancellation,
          metrics: options.metrics,
        )
      end

      def write_batches(io : IO, schema : Arrow::Schema, batches : ::Array(Arrow::RecordBatch)) : Nil
        writer = AvroWriter.new(io, schema, codec: @writer_options.codec, block_rows: @writer_options.block_rows)
        begin
          batches.each { |b| writer.write_batch(b) }
        ensure
          writer.close
        end
      end

      def write_stream(io : IO, stream : Arrow::BatchStream) : Int64
        writer = AvroWriter.new(io, stream.schema, codec: @writer_options.codec, block_rows: @writer_options.block_rows)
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
