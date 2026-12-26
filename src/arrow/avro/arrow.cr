require "arrow-array"
require "object-store"
require "./arrow_schema"
require "./column_decoder"
require "./column_encoder"
require "./ocf"

module Arrow
  module Avro
    # Writes `Arrow::RecordBatch`es to Avro OCF bytes, `IO`, or `ObjectStore`.
    #
    # ```
    # io = IO::Memory.new
    # writer = Arrow::Avro::AvroWriter.new(io, schema, codec: Arrow::Avro::OcfCodec::Snappy)
    # begin
    #   writer.write_batch(batch)
    # ensure
    #   writer.close
    # end
    # ```
    class AvroWriter
      # A block ends when it holds this many bytes, even if it has fewer rows than
      # `block_rows`.
      MAX_BLOCK_BYTES = 16 * 1024 * 1024

      # Source `Arrow::Schema` for incoming record batches.
      getter arrow_schema : Arrow::Schema
      # Target Avro record schema written to the OCF header.
      getter avro_schema : Schema
      # OCF block compression codec.
      getter codec : OcfCodec
      # Total number of rows written across all batches.
      getter rows_written : Int64 = 0_i64

      @ocf : OcfWriter
      @block = RawBuffer.new
      @block_rows : Int32

      # Creates a streaming `AvroWriter` targeting `io` for `arrow_schema`.
      #
      # If `avro_schema` is omitted, it is derived automatically via `ArrowSchemaMapper.from_arrow`.
      # `compression_level` is that of `OcfWriter`.
      def initialize(
        io : IO,
        @arrow_schema : Arrow::Schema,
        @codec : OcfCodec = OcfCodec::Deflate,
        avro_schema : Schema? = nil,
        @block_rows : Int32 = 4096,
        metadata : Hash(::String, ::String | Bytes)? = nil,
        compression_level : Int32? = nil,
      )
        @avro_schema = avro_schema || ArrowSchemaMapper.from_arrow(@arrow_schema)
        unless @avro_schema.fields.size == @arrow_schema.size
          raise SchemaError.new("Avro schema has #{@avro_schema.fields.size} fields but the Arrow schema has #{@arrow_schema.size}")
        end
        @ocf = OcfWriter.new(io, @avro_schema, codec: @codec, metadata: metadata, compression_level: compression_level)
      end

      # Encodes all active rows of `batch` (honoring any selection vector) into
      # OCF blocks and returns the number of rows written.
      def write_batch(batch : Arrow::RecordBatch) : Int64
        rows = batch.row_count
        return 0_i64 if rows == 0
        encoders = create_encoders(batch)
        selection = batch.selection

        block = @block
        block.clear
        block_start = 0
        row = 0
        while row < rows
          physical_row = selection ? selection[row].to_i32 : row
          encoders.each(&.write(block, physical_row))
          row += 1
          if row - block_start >= @block_rows || block.size >= MAX_BLOCK_BYTES || row == rows
            @ocf.write_raw_block((row - block_start).to_i64, block.to_slice)
            @rows_written += row - block_start
            block.clear
            block_start = row
          end
        end
        rows.to_i64
      end

      private def create_encoders(batch : Arrow::RecordBatch) : ::Array(ColumnEncoder)
        fields = @avro_schema.fields
        unless batch.column_count == fields.size
          raise CodecError.new("Batch has #{batch.column_count} columns but the Avro schema has #{fields.size} fields")
        end
        batch.columns.map_with_index do |column, i|
          ColumnEncoder.create(column, fields[i].schema, @arrow_schema[i].name)
        end
      end

      # Flushes any remaining data and closes the underlying `OcfWriter`.
      def close : Nil
        @ocf.close
      end

      # Encodes `batches` into an in-memory Avro OCF byte slice.
      def self.write_batches(
        batches : ::Array(Arrow::RecordBatch),
        schema : Arrow::Schema,
        codec : OcfCodec = OcfCodec::Deflate,
        block_rows : Int32 = 4096,
      ) : Bytes
        io = IO::Memory.new
        writer = new(io, schema, codec: codec, block_rows: block_rows)
        begin
          batches.each { |b| writer.write_batch(b) }
        ensure
          writer.close
        end
        io.to_slice
      end

      # Encodes `batches` directly to an `ObjectStore` at `path` and returns
      # total rows written.
      #
      # ```
      # store = ObjectStore::MemoryObjectStore.new
      # rows = Arrow::Avro::AvroWriter.write_to_store(
      #   store,
      #   "sales/part-000.avro",
      #   [batch],
      #   schema,
      #   codec: Arrow::Avro::OcfCodec::Snappy,
      # )
      # ```
      def self.write_to_store(
        store : ::ObjectStore,
        path : ::String,
        batches : ::Array(Arrow::RecordBatch),
        schema : Arrow::Schema,
        codec : OcfCodec = OcfCodec::Deflate,
        block_rows : Int32 = 4096,
      ) : Int64
        rows = 0_i64
        store.open_write(path) do |io|
          writer = new(io, schema, codec: codec, block_rows: block_rows)
          begin
            batches.each { |b| rows += writer.write_batch(b) }
          ensure
            writer.close
          end
        end
        rows
      end
    end

    # Streams Avro OCF data into `Arrow::RecordBatch`es using direct
    # `Pointer(UInt8)` decoding into pre-sized `AlignedBuffer` / `Utf8ViewArray` builders,
    # with true projection pushdown (non-projected fields skipped directly via pointer
    # arithmetic) and deterministic `MemoryPool` cleanup.
    #
    # ```
    # reader = Arrow::Avro::AvroBatchReader.new(
    #   IO::Memory.new(bytes, writable: false),
    #   pool: pool,
    #   projection: [0, 1],
    #   batch_size: 4096,
    # )
    # batches = reader.read_all
    # begin
    #   batches.sum(&.row_count)
    # ensure
    #   batches.each(&.release)
    # end
    # ```
    class AvroBatchReader
      # A batch ends after a block when it was decoded from this many bytes, even if
      # it has fewer rows than `#batch_size`.
      MAX_BATCH_BYTES = 32 * 1024 * 1024
      # Batches of schemas with very many columns have fewer rows, so that column
      # buffers begin with at most this size.
      MAX_BUFFER_BYTES = 256_i64 * 1024 * 1024

      # Source Avro schema parsed from the OCF file header.
      getter avro_schema : Schema
      # Full unprojected `Arrow::Schema` mapped from `#avro_schema`.
      getter full_schema : Arrow::Schema
      # Output `Arrow::Schema` matching `#projection` (or `#full_schema` if unprojected).
      getter output_schema : Arrow::Schema
      # Optional column projection indices applied while decoding, or `nil` for all columns.
      getter projection : ::Array(Int32)?
      # Target maximum number of rows emitted per `Arrow::RecordBatch`.
      getter batch_size : Int32

      # :nodoc:
      property metrics : Arrow::Stats::ReadMetrics? = nil

      @ocf : OcfReader
      @pool : Arrow::MemoryPool
      # Plans of the columns that are decoded, and the output columns they are for.
      @sources = [] of ColumnPlan
      @source_of_output : ::Array(Int32)
      @decoder : ColumnDecoder
      @max_rows : Int32

      # The current block: the end of the last row that was read, the end of the
      # block, and the number of rows left.
      @position : Pointer(UInt8) = Pointer(UInt8).null
      @block_end : Pointer(UInt8) = Pointer(UInt8).null
      @block_rows = 0_i64
      @finished = false
      @failure : Exception?

      # Opens an Avro OCF stream on `io` for Arrow batch decoding with optional
      # column `projection` and target `batch_size`.
      #
      # With `nested_as_json`, arrays, maps, records, and unions are read as JSON text
      # instead of lists, maps, structs, and unions. `unions_as_json` does so for unions
      # only. `enums_as_dictionary` reads enums as dictionaries of their symbols instead
      # of as text, and `uuids_as_text` keeps UUIDs stored as text. Blocks of more than `max_block_size` bytes when
      # decompressed are rejected.
      def initialize(
        io : IO,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @projection : ::Array(Int32)? = nil,
        @batch_size : Int32 = 8192,
        *,
        nested_as_json : Bool = false,
        unions_as_json : Bool = false,
        enums_as_dictionary : Bool = false,
        uuids_as_text : Bool = false,
        max_block_size : Int32 = OcfReader::DEFAULT_MAX_BLOCK_SIZE,
      )
        raise ArgumentError.new("batch_size must be > 0") if @batch_size <= 0
        @ocf = OcfReader.new(io, max_block_size: max_block_size)
        @avro_schema = @ocf.schema
        plans = ColumnPlan.of_root(@avro_schema, TypeOptions.new(nested_as_json, unions_as_json, enums_as_dictionary, uuids_as_text))
        @full_schema = ArrowSchemaMapper.to_arrow(@avro_schema, plans)
        indices = @projection || (0...@full_schema.size).to_a
        @output_schema = @projection ? @full_schema.project(indices) : @full_schema

        # A field that is projected repeatedly is decoded once.
        source_of_field = ::Array(Int32).new(plans.size, -1)
        @source_of_output = indices.map do |field|
          if source_of_field[field] < 0
            source_of_field[field] = @sources.size
            @sources << plans[field]
          end
          source_of_field[field]
        end
        @decoder = ColumnDecoder.new(plans, source_of_field)
        width = @sources.sum(1_i64, &.slot_width)
        @max_rows = (MAX_BUFFER_BYTES // width).clamp(1_i64, @batch_size.to_i64).to_i32
      end

      # Decodes and yields `Arrow::RecordBatch`es of up to `#batch_size` rows,
      # stopping after `fetch` total rows if specified. Caller owns and must
      # `#release` each yielded batch.
      def each_batch(fetch : Int64? = nil, & : Arrow::RecordBatch ->) : Nil
        left = fetch || Int64::MAX
        while left > 0 && (batch = next_batch(left))
          left -= batch.row_count
          yield batch
        end
      end

      # Returns the next batch of up to `limit` rows, or `nil` at the end of the
      # file. Caller owns and must `#release` it. After an error, all further calls raise
      # the same.
      def next_batch(limit : Int64 = Int64::MAX) : Arrow::RecordBatch?
        @failure.try { |error| raise error }
        return if @finished
        max_rows = Math.min(@max_rows.to_i64, limit).to_i32
        builders : ::Array(ColumnBuilder)? = nil
        rows = 0
        bytes = 0_i64
        @decoder.start_batch
        begin
          while rows < max_rows && (@block_rows > 0 || (bytes < MAX_BATCH_BYTES && next_block))
            count = Math.min(@block_rows, (max_rows - rows).to_i64).to_i32
            if builders
              builders.each(&.ensure_capacity(rows + count, rows))
            else
              builders = create_builders(count)
            end
            start = @position
            @position = @decoder.decode(start, @block_end, builders, rows...rows + count)
            bytes += @position - start
            rows += count
            @block_rows -= count
            check_block_end if @block_rows == 0
          end
          return build_batch(builders, rows) if builders
        rescue ex
          @failure = ex
          builders.try(&.each(&.release))
          raise ex
        end
        @finished = true
        nil
      end

      # Collects all decoded `Arrow::RecordBatch`es (up to `fetch` rows if set).
      # Caller owns and must `#release` each returned batch.
      def read_all(fetch : Int64? = nil) : ::Array(Arrow::RecordBatch)
        batches = [] of Arrow::RecordBatch
        begin
          each_batch(fetch: fetch) { |b| batches << b }
          batches
        rescue ex
          batches.each(&.release)
          raise ex
        end
      end

      # Moves to the next block that has rows. Returns `false` if there is none.
      private def next_block : Bool
        while block = @ocf.next_block_scratch
          @metrics.try(&.record_row_group_read)
          @block_rows, payload = block
          @position = payload.to_unsafe
          @block_end = @position + payload.size
          return true if @block_rows > 0
          check_block_end
        end
        false
      end

      private def check_block_end : Nil
        left = @block_end - @position
        raise CodecError.new("Avro OCF block has #{left} bytes left after its last record") if left != 0
      end

      private def create_builders(capacity : Int32) : ::Array(ColumnBuilder)
        builders = ::Array(ColumnBuilder).new(@sources.size)
        @sources.each { |plan| builders << ColumnBuilder.new(plan, capacity, @pool) }
        builders
      rescue ex
        builders.try(&.each(&.release))
        raise ex
      end

      private def build_batch(builders : ::Array(ColumnBuilder), rows : Int32) : Arrow::RecordBatch
        decoded = ::Array(Arrow::ColumnArray).new(builders.size)
        begin
          builders.each { |builder| decoded << builder.finish(rows) }
          taken = ::Array(Bool).new(decoded.size, false)
          columns = @source_of_output.map do |source|
            next decoded[source].retain.as(Arrow::ColumnArray) if taken[source]
            taken[source] = true
            decoded[source]
          end
          Arrow::RecordBatch.new(@output_schema, columns, rows, nil)
        rescue ex
          decoded.each(&.release)
          raise ex
        end
      end
    end

    # Pull-based `Arrow::BatchStream` over an Avro OCF stream, decoding one
    # batch at a time with bounded memory, projection pushdown, and block
    # read metrics. Wrap with `Arrow::File::LimitedBatchStream` for limit,
    # cooperative cancellation, and row-count metrics.
    #
    # ```
    # reader = Arrow::Avro::AvroBatchReader.new(IO::Memory.new(bytes, writable: false), pool: pool)
    # stream = Arrow::Avro::AvroBatchStream.new(reader)
    # while batch = stream.next_batch
    #   begin
    #     batch.row_count
    #   ensure
    #     batch.release
    #   end
    # end
    # ```
    class AvroBatchStream
      include Arrow::BatchStream

      # Output `Arrow::Schema` of batches yielded by this stream.
      getter schema : Arrow::Schema

      @reader : AvroBatchReader
      @closed : Bool = false

      # Wraps an `AvroBatchReader` as a pull-based `Arrow::BatchStream`.
      def initialize(@reader : AvroBatchReader, metrics : Arrow::Stats::ReadMetrics? = nil)
        @schema = @reader.output_schema
        @reader.metrics = metrics if metrics
      end

      # Decodes and returns the next `Arrow::RecordBatch`, or `nil` at EOF or after `#close`.
      # Caller owns and must `#release` returned batches.
      def next_batch : Arrow::RecordBatch?
        return if @closed
        batch = @reader.next_batch
        close unless batch
        batch
      end

      # Marks the stream closed; subsequent `#next_batch` calls return `nil`.
      def close : Nil
        @closed = true
      end
    end
  end
end
