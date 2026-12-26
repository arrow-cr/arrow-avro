require "arrow-file"
require "./arrow"

module Arrow
  module Avro
    # Writer and reader batching options for `Arrow::Avro::Format`.
    #
    # ```
    # opts = Arrow::Avro::WriterOptions.new(
    #   codec: Arrow::Avro::OcfCodec::Snappy,
    #   block_rows: 2048,
    #   batch_size: 4096,
    # )
    # fmt = Arrow::Avro::Format.new(opts)
    # ```
    struct WriterOptions
      # Compression codec used when writing Avro OCF blocks.
      getter codec : OcfCodec
      # Maximum number of rows buffered per OCF data block when writing.
      getter block_rows : Int32
      # Target number of rows per `Arrow::RecordBatch` when reading.
      getter batch_size : Int32
      # Whether arrays, maps, records, and unions are read as JSON text, as in
      # arrow-avro 1.0.0, instead of as lists, maps, structs, and unions.
      getter? nested_as_json : Bool
      # Largest size of a decompressed block that is read.
      getter max_block_size : Int32
      # Whether unions of more than one type besides null are read as text or JSON.
      getter? unions_as_json : Bool
      # Whether enums are read as dictionaries of their symbols instead of as text.
      getter? enums_as_dictionary : Bool
      # Whether UUIDs stored as text are read as text instead of as `FixedSizeBinary(16)`.
      getter? uuids_as_text : Bool
      # Compression level for `OcfCodec#levels`, or `nil` for a fast one.
      getter compression_level : Int32?

      # Creates writer/reader options for `Arrow::Avro::Format`.
      #
      # Raises `ArgumentError` if a size is not positive.
      def initialize(
        @codec : OcfCodec = OcfCodec::Null,
        @block_rows : Int32 = 4096,
        @batch_size : Int32 = 4096,
        @nested_as_json : Bool = false,
        @max_block_size : Int32 = OcfReader::DEFAULT_MAX_BLOCK_SIZE,
        @unions_as_json : Bool = false,
        @enums_as_dictionary : Bool = false,
        @uuids_as_text : Bool = false,
        @compression_level : Int32? = nil,
      )
        raise ArgumentError.new("block_rows must be > 0") if @block_rows <= 0
        raise ArgumentError.new("batch_size must be > 0") if @batch_size <= 0
        raise ArgumentError.new("max_block_size must be > 0") if @max_block_size <= 0
      end
    end

    # Parsed Avro OCF file metadata implementing `Arrow::File::Metadata`.
    #
    # ```
    # fmt = Arrow::Avro::Format.new
    # meta = fmt.read_metadata(IO::Memory.new(bytes, writable: false))
    # meta.row_count   # => total rows across all OCF blocks
    # meta.block_count # => number of OCF data blocks
    # meta.codec       # => Arrow::Avro::OcfCodec::Snappy
    # meta.avro_schema # => Arrow::Avro::Schema
    # ```
    struct FileMetadata
      include Arrow::File::Metadata

      # Mapped `Arrow::Schema` corresponding to `#avro_schema`.
      getter schema : Arrow::Schema
      # Original Avro record schema stored in the file's `avro.schema` header entry.
      getter avro_schema : Schema
      # OCF block compression codec declared in the file header.
      getter codec : OcfCodec
      # Total number of records across all OCF data blocks.
      getter row_count : Int64
      # Total number of OCF data blocks in the file.
      getter block_count : Int32
      # Raw OCF header metadata entries (`key => value bytes`).
      getter metadata : Hash(::String, Bytes)

      # Creates a `FileMetadata` instance from parsed Avro OCF header and block scan results.
      def initialize(
        @schema : Arrow::Schema,
        @avro_schema : Schema,
        @codec : OcfCodec,
        @row_count : Int64,
        @block_count : Int32,
        @metadata : Hash(::String, Bytes) = {} of ::String => Bytes,
      )
      end

      # Returns `#block_count` as the `Arrow::File::Metadata` row-group count.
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

      # Configured writer and reader batching options.
      getter writer_options : WriterOptions

      # Creates an Avro `Format` using the given `writer_options`.
      def initialize(@writer_options : WriterOptions = WriterOptions.new)
      end

      # Creates an Avro `Format` with explicit options.
      def initialize(
        *,
        codec : OcfCodec,
        block_rows : Int32 = 4096,
        batch_size : Int32 = 4096,
        nested_as_json : Bool = false,
        max_block_size : Int32 = OcfReader::DEFAULT_MAX_BLOCK_SIZE,
        unions_as_json : Bool = false,
        enums_as_dictionary : Bool = false,
        uuids_as_text : Bool = false,
        compression_level : Int32? = nil,
      )
        @writer_options = WriterOptions.new(codec, block_rows, batch_size, nested_as_json, max_block_size,
          unions_as_json, enums_as_dictionary, uuids_as_text, compression_level)
      end

      # Returns the configured OCF compression codec.
      def codec : OcfCodec
        @writer_options.codec
      end

      # Returns the configured maximum rows per OCF block when writing.
      def block_rows : Int32
        @writer_options.block_rows
      end

      # Returns the configured target rows per Arrow `RecordBatch` when reading.
      def batch_size : Int32
        @writer_options.batch_size
      end

      # Returns the canonical format name (`"avro"`).
      def name : ::String
        "avro"
      end

      # Returns recognized file extensions (`[".avro"]`).
      def file_extensions : ::Array(::String)
        [".avro"]
      end

      # Reads the Avro OCF header and scans block headers in `io` without
      # decompressing payloads, returning `FileMetadata`.
      def read_metadata(io : IO) : FileMetadata
        reader = OcfReader.new(io)
        arrow_schema = ArrowSchemaMapper.to_arrow(
          reader.schema,
          nested_as_json: @writer_options.nested_as_json?,
          unions_as_json: @writer_options.unions_as_json?,
          enums_as_dictionary: @writer_options.enums_as_dictionary?,
          uuids_as_text: @writer_options.uuids_as_text?,
        )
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

      # Opens a streaming `Arrow::BatchStream` over `io`, honoring column projection,
      # row limits, predicate pruning, cooperative cancellation, and `ReadMetrics`.
      def open_stream(io : IO, options : Arrow::File::ReadOptions) : Arrow::BatchStream
        options.cancellation.try(&.check!)

        reader = AvroBatchReader.new(
          io,
          pool: options.pool,
          projection: options.projection,
          batch_size: @writer_options.batch_size,
          nested_as_json: @writer_options.nested_as_json?,
          unions_as_json: @writer_options.unions_as_json?,
          enums_as_dictionary: @writer_options.enums_as_dictionary?,
          uuids_as_text: @writer_options.uuids_as_text?,
          max_block_size: @writer_options.max_block_size,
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

      # Writes all `batches` conforming to `schema` to `io` as an Avro OCF file.
      def write_batches(io : IO, schema : Arrow::Schema, batches : ::Array(Arrow::RecordBatch)) : Nil
        writer = AvroWriter.new(io, schema, codec: @writer_options.codec, block_rows: @writer_options.block_rows,
          compression_level: @writer_options.compression_level)
        begin
          batches.each { |b| writer.write_batch(b) }
        ensure
          writer.close
        end
      end

      # Consumes `stream` (releasing each batch) and writes its rows to `io` as
      # an Avro OCF file, returning the total number of rows written.
      def write_stream(io : IO, stream : Arrow::BatchStream) : Int64
        # The stream is closed even if there is no writer for its schema.
        writer = AvroWriter.new(io, stream.schema, codec: @writer_options.codec, block_rows: @writer_options.block_rows,
          compression_level: @writer_options.compression_level)
        total_rows = 0_i64
        stream.each_batch do |batch|
          begin
            total_rows += writer.write_batch(batch)
          ensure
            batch.release
          end
        end
        total_rows
      ensure
        begin
          writer.try(&.close)
        ensure
          stream.close
        end
      end
    end
  end
end
