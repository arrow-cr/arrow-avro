require "arrow-array"
require "object-store"
require "./ocf"

module Arrow
  module Avro
    # Maps between Avro 1.11 `Record` schemas and `Arrow::Schema`.
    #
    # Handles nullable unions (`["null", T]`), logical types (`date`,
    # `timestamp-millis`, `timestamp-micros`, `timestamp-nanos`, `decimal`),
    # and primitive/binary/string conversions in both directions.
    #
    # ```
    # arrow_schema = Arrow::Schema.new([
    #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    #   Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
    # ])
    # avro_schema = Arrow::Avro::ArrowSchemaMapper.from_arrow(arrow_schema, record_name: "User")
    # round_tripped = Arrow::Avro::ArrowSchemaMapper.to_arrow(avro_schema)
    # round_tripped.column_names # => ["id", "name"]
    # ```
    module ArrowSchemaMapper
      extend self

      # Converts a top-level Avro `Record` schema into an `Arrow::Schema`.
      #
      # Raises `SchemaError` if `avro_schema` is not a `TypeKind::Record`.
      def to_arrow(avro_schema : Schema) : Arrow::Schema
        unless avro_schema.kind.record?
          raise SchemaError.new("Arrow conversion requires a top-level Avro record schema, got #{avro_schema.kind}")
        end
        fields = avro_schema.fields.map do |f|
          dt, nullable = avro_type_to_arrow(f.schema)
          Arrow::Field.new(f.name, dt, nullable: nullable)
        end
        Arrow::Schema.new(fields)
      end

      # Maps an individual Avro field `schema` to `{arrow_data_type, nullable}`.
      def avro_type_to_arrow(schema : Schema) : {Arrow::DataType, Bool}
        if schema.nullable_union?
          inner = schema.non_null_branch.not_nil!
          dt, _ = avro_type_to_arrow(inner)
          return {dt, true}
        end

        case schema.kind
        when .null?
          {Arrow::DataType.null, true}
        when .boolean?
          {Arrow::DataType.boolean, false}
        when .int?
          if schema.logical_type == "date"
            {Arrow::DataType.date32, false}
          else
            {Arrow::DataType.int32, false}
          end
        when .long?
          case schema.logical_type
          when "timestamp-millis"
            {Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "UTC"), false}
          when "timestamp-micros"
            {Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"), false}
          when "timestamp-nanos"
            {Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"), false}
          else
            {Arrow::DataType.int64, false}
          end
        when .float?
          {Arrow::DataType.float32, false}
        when .double?
          {Arrow::DataType.float64, false}
        when .string?, .enum?
          {Arrow::DataType.utf8_view, false}
        when .bytes?, .fixed?
          if schema.logical_type == "decimal"
            prec = schema.precision || 38
            scale = schema.scale || 0
            {Arrow::DataType.decimal128(prec, scale), false}
          else
            {Arrow::DataType.binary_view, false}
          end
        when .union?
          # Multi-branch union: fall back to string representation or nullable if contains null
          nullable = schema.branches.any?(&.kind.null?)
          {Arrow::DataType.utf8_view, nullable}
        else
          # Nested record/array/map serialized to JSON string if flattened into Arrow
          {Arrow::DataType.utf8_view, false}
        end
      end

      # Converts an `Arrow::Schema` into an Avro `Record` schema named `record_name`.
      def from_arrow(arrow_schema : Arrow::Schema, record_name : ::String = "record", namespace : ::String? = nil) : Schema
        fields = arrow_schema.fields.map do |f|
          base = arrow_type_to_avro(f.data_type)
          if f.nullable? && !base.kind.null?
            Field.new(f.name, Schema.nullable(base), default: JSON::Any.new(nil), has_default: true)
          else
            Field.new(f.name, base)
          end
        end
        Schema.record(record_name, fields, namespace: namespace)
      end

      # Maps a single `Arrow::DataType` to its corresponding non-null Avro `Schema`.
      def arrow_type_to_avro(dt : Arrow::DataType) : Schema
        case dt.kind
        when .null?
          Schema.null
        when .boolean?
          Schema.boolean
        when .int8?, .int16?, .int32?, .uint8?, .uint16?
          Schema.int
        when .int64?, .uint32?, .uint64?
          Schema.long
        when .float32?
          Schema.float
        when .float64?
          Schema.double
        when .utf8_view?
          Schema.string
        when .binary_view?
          Schema.bytes
        when .date32?
          Schema.date
        when .timestamp?
          case dt.time_unit || Arrow::TimeUnit::Microsecond
          when .millisecond?
            Schema.timestamp_millis
          when .microsecond?
            Schema.timestamp_micros
          when .nanosecond?
            Schema.long(logical_type: "timestamp-nanos")
          else
            Schema.timestamp_micros
          end
        when .decimal128?
          Schema.decimal(dt.decimal_precision.to_i32, dt.decimal_scale.to_i32)
        else
          Schema.string
        end
      end
    end

    private enum FastFieldKind : UInt8
      Null
      Boolean
      Int32
      Int64
      Float32
      Float64
      String
      Bytes
      Fixed
      Enum
      DecimalBytes
      DecimalFixed
      Fallback
    end

    private struct FieldPlan
      getter kind : FastFieldKind
      getter? nullable_union : Bool
      getter null_branch_idx : Int32
      getter out_col : Int32
      getter fixed_size : Int32
      getter schema : Schema
      getter raw_schema : Schema

      def initialize(
        @kind : FastFieldKind,
        @nullable_union : Bool,
        @null_branch_idx : Int32,
        @out_col : Int32,
        @fixed_size : Int32,
        @schema : Schema,
        @raw_schema : Schema,
      )
      end
    end

    # Pre-sized direct-to-`AlignedBuffer` column builder for `AvroBatchReader`.
    # Eliminates per-row `BufferBuilder` growth checks, `ValidityBitmapBuilder`
    # calls, intermediate `String`/`Bytes` allocations, and `Avro::Value` boxing.
    private class DirectColumnBuilder
      DATA_BLOCK_SIZE = 64 * 1024

      getter data_type : Arrow::DataType
      getter? has_validity : Bool

      @pool : Arrow::MemoryPool
      @cap : Int32
      @null_count : Int32 = 0
      @val_buf : Arrow::AlignedBuffer? = nil
      @val_ptr : Pointer(UInt8) = Pointer(UInt8).null

      @bool_buf : Arrow::AlignedBuffer? = nil
      @bool_ptr : Pointer(UInt8) = Pointer(UInt8).null
      @i32_buf : Arrow::AlignedBuffer? = nil
      @i32_ptr : Pointer(Int32) = Pointer(Int32).null
      @i64_buf : Arrow::AlignedBuffer? = nil
      @i64_ptr : Pointer(Int64) = Pointer(Int64).null
      @f32_buf : Arrow::AlignedBuffer? = nil
      @f32_ptr : Pointer(Float32) = Pointer(Float32).null
      @f64_buf : Arrow::AlignedBuffer? = nil
      @f64_ptr : Pointer(Float64) = Pointer(Float64).null
      @dec_buf : Arrow::AlignedBuffer? = nil
      @dec_ptr : Pointer(Int128) = Pointer(Int128).null

      @views_buf : Arrow::AlignedBuffer? = nil
      @views_ptr : Pointer(Arrow::StringView) = Pointer(Arrow::StringView).null
      @data_bufs : ::Array(Arrow::AlignedBuffer) = [] of Arrow::AlignedBuffer
      @cur_data_buf : Arrow::AlignedBuffer? = nil
      @cur_data_ptr : Pointer(UInt8) = Pointer(UInt8).null
      @cur_data_off : Int32 = 0
      @cur_data_cap : Int32 = 0
      @is_binary : Bool = false

      def initialize(
        @data_type : Arrow::DataType,
        nullable : Bool,
        capacity : Int32,
        @pool : Arrow::MemoryPool,
      )
        @cap = Math.max(capacity, 1)
        @has_validity = nullable && !@data_type.kind.null?

        begin
          if @has_validity
            words = Arrow::ValidityBitmap.words_for_bits(@cap)
            vb = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: @pool, zero: true)
            @val_buf = vb
            @val_ptr = vb.data_ptr
          end

          case @data_type.kind
          when .null?
            # No value buffer needed
          when .boolean?
            words = Arrow::ValidityBitmap.words_for_bits(@cap)
            b = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: @pool, zero: true)
            @bool_buf = b
            @bool_ptr = b.data_ptr
          when .int32?, .date32?
            b = Arrow::AlignedBuffer.allocate(@cap.to_i64 * sizeof(Int32), pool: @pool, zero: nullable)
            @i32_buf = b
            @i32_ptr = b.as_ptr(Int32)
          when .int64?, .timestamp?
            b = Arrow::AlignedBuffer.allocate(@cap.to_i64 * sizeof(Int64), pool: @pool, zero: nullable)
            @i64_buf = b
            @i64_ptr = b.as_ptr(Int64)
          when .float32?
            b = Arrow::AlignedBuffer.allocate(@cap.to_i64 * sizeof(Float32), pool: @pool, zero: nullable)
            @f32_buf = b
            @f32_ptr = b.as_ptr(Float32)
          when .float64?
            b = Arrow::AlignedBuffer.allocate(@cap.to_i64 * sizeof(Float64), pool: @pool, zero: nullable)
            @f64_buf = b
            @f64_ptr = b.as_ptr(Float64)
          when .decimal128?
            b = Arrow::AlignedBuffer.allocate(@cap.to_i64 * sizeof(Int128), pool: @pool, zero: nullable)
            @dec_buf = b
            @dec_ptr = b.as_ptr(Int128)
          when .binary_view?
            @is_binary = true
            b = Arrow::AlignedBuffer.allocate(@cap.to_i64 * sizeof(Arrow::StringView), pool: @pool, zero: false)
            @views_buf = b
            @views_ptr = b.as_ptr(Arrow::StringView)
          else
            b = Arrow::AlignedBuffer.allocate(@cap.to_i64 * sizeof(Arrow::StringView), pool: @pool, zero: false)
            @views_buf = b
            @views_ptr = b.as_ptr(Arrow::StringView)
          end
        rescue ex
          release
          raise ex
        end
      end

      # Ensures space for at least `needed` rows (called once per block chunk, never per row).
      def ensure_capacity(needed : Int32, current_rows : Int32) : Nil
        return if needed <= @cap
        new_cap = Math.max(@cap * 2, needed)

        if vb = @val_buf
          new_words = Arrow::ValidityBitmap.words_for_bits(new_cap)
          new_vb = Arrow::AlignedBuffer.allocate(new_words.to_i64 * 8, pool: @pool, zero: true)
          old_bytes = Arrow::ValidityBitmap.bytes_for_bits(current_rows)
          if old_bytes > 0
            Intrinsics.memcpy(new_vb.data_ptr.as(Void*), vb.data_ptr.as(Void*), old_bytes.to_u64, false)
          end
          vb.release
          @val_buf = new_vb
          @val_ptr = new_vb.data_ptr
        end

        if b = @bool_buf
          new_words = Arrow::ValidityBitmap.words_for_bits(new_cap)
          nb = Arrow::AlignedBuffer.allocate(new_words.to_i64 * 8, pool: @pool, zero: true)
          old_bytes = Arrow::ValidityBitmap.bytes_for_bits(current_rows)
          if old_bytes > 0
            Intrinsics.memcpy(nb.data_ptr.as(Void*), b.data_ptr.as(Void*), old_bytes.to_u64, false)
          end
          b.release
          @bool_buf = nb
          @bool_ptr = nb.data_ptr
        elsif b = @i32_buf
          nb = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Int32), pool: @pool, zero: @has_validity)
          Intrinsics.memcpy(nb.data_ptr.as(Void*), b.data_ptr.as(Void*), (current_rows.to_i64 * sizeof(Int32)).to_u64, false) if current_rows > 0
          b.release
          @i32_buf = nb
          @i32_ptr = nb.as_ptr(Int32)
        elsif b = @i64_buf
          nb = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Int64), pool: @pool, zero: @has_validity)
          Intrinsics.memcpy(nb.data_ptr.as(Void*), b.data_ptr.as(Void*), (current_rows.to_i64 * sizeof(Int64)).to_u64, false) if current_rows > 0
          b.release
          @i64_buf = nb
          @i64_ptr = nb.as_ptr(Int64)
        elsif b = @f32_buf
          nb = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Float32), pool: @pool, zero: @has_validity)
          Intrinsics.memcpy(nb.data_ptr.as(Void*), b.data_ptr.as(Void*), (current_rows.to_i64 * sizeof(Float32)).to_u64, false) if current_rows > 0
          b.release
          @f32_buf = nb
          @f32_ptr = nb.as_ptr(Float32)
        elsif b = @f64_buf
          nb = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Float64), pool: @pool, zero: @has_validity)
          Intrinsics.memcpy(nb.data_ptr.as(Void*), b.data_ptr.as(Void*), (current_rows.to_i64 * sizeof(Float64)).to_u64, false) if current_rows > 0
          b.release
          @f64_buf = nb
          @f64_ptr = nb.as_ptr(Float64)
        elsif b = @dec_buf
          nb = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Int128), pool: @pool, zero: @has_validity)
          Intrinsics.memcpy(nb.data_ptr.as(Void*), b.data_ptr.as(Void*), (current_rows.to_i64 * sizeof(Int128)).to_u64, false) if current_rows > 0
          b.release
          @dec_buf = nb
          @dec_ptr = nb.as_ptr(Int128)
        elsif b = @views_buf
          nb = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Arrow::StringView), pool: @pool, zero: false)
          Intrinsics.memcpy(nb.data_ptr.as(Void*), b.data_ptr.as(Void*), (current_rows.to_i64 * sizeof(Arrow::StringView)).to_u64, false) if current_rows > 0
          b.release
          @views_buf = nb
          @views_ptr = nb.as_ptr(Arrow::StringView)
        end

        @cap = new_cap
      end

      @[AlwaysInline]
      private def mark_valid(row : Int32) : Nil
        if @has_validity
          @val_ptr[row >> 3] |= (1_u8 << (row & 7))
        end
      end

      @[AlwaysInline]
      def set_null(row : Int32) : Nil
        @null_count += 1
        unless @views_ptr.null?
          @views_ptr[row] = Arrow::StringView.new
        end
      end

      @[AlwaysInline]
      def set_bool(row : Int32, v : Bool) : Nil
        @bool_ptr[row >> 3] |= (1_u8 << (row & 7)) if v
        mark_valid(row)
      end

      @[AlwaysInline]
      def set_i32(row : Int32, v : Int32) : Nil
        @i32_ptr[row] = v
        mark_valid(row)
      end

      @[AlwaysInline]
      def set_i64(row : Int32, v : Int64) : Nil
        @i64_ptr[row] = v
        mark_valid(row)
      end

      @[AlwaysInline]
      def set_f32(row : Int32, v : Float32) : Nil
        @f32_ptr[row] = v
        mark_valid(row)
      end

      @[AlwaysInline]
      def set_f64(row : Int32, v : Float64) : Nil
        @f64_ptr[row] = v
        mark_valid(row)
      end

      @[AlwaysInline]
      def set_dec128(row : Int32, v : Int128) : Nil
        @dec_ptr[row] = v
        mark_valid(row)
      end

      @[AlwaysInline]
      def set_bytes_ptr(row : Int32, src : Pointer(UInt8), len : Int32) : Nil
        if len <= Arrow::StringView::INLINE_MAX_LEN
          @views_ptr[row] = Arrow::StringView.make_inline(src, len)
        else
          if @cur_data_off + len > @cur_data_cap
            rotate_data_block(len)
          end
          off = @cur_data_off
          Intrinsics.memcpy((@cur_data_ptr + off).as(Void*), src.as(Void*), len.to_u64, false)
          @cur_data_off = off + len
          @views_ptr[row] = Arrow::StringView.make_outline(src, len, @data_bufs.size, off)
        end
        mark_valid(row)
      end

      private def rotate_data_block(needed : Int32) : Nil
        if cur = @cur_data_buf
          if @cur_data_off > 0
            if @cur_data_off < @cur_data_cap
              sliced = cur.slice(0, @cur_data_off)
              cur.release
              @data_bufs << sliced
            else
              @data_bufs << cur
            end
          else
            cur.release
          end
          @cur_data_buf = nil
        end
        cap = Math.max(DATA_BLOCK_SIZE, needed)
        nb = Arrow::AlignedBuffer.allocate(cap.to_i64, pool: @pool, zero: false)
        @cur_data_buf = nb
        @cur_data_ptr = nb.data_ptr
        @cur_data_off = 0
        @cur_data_cap = cap
      end

      def finish(row_count : Int32) : Arrow::ColumnArray
        validity : Arrow::ValidityBitmap? = nil
        if vb = @val_buf
          @val_buf = nil
          @val_ptr = Pointer(UInt8).null
          if @null_count == 0
            vb.release
          else
            validity = Arrow::ValidityBitmap.new(vb, 0, row_count, @null_count)
          end
        end

        if b = @bool_buf
          @bool_buf = nil
          @bool_ptr = Pointer(UInt8).null
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(b, 0, row_count), validity, row_count)
        elsif b = @i32_buf
          @i32_buf = nil
          @i32_ptr = Pointer(Int32).null
          Arrow::Int32Array.new(trim_buf(b, row_count * sizeof(Int32)), row_count, validity, @data_type)
        elsif b = @i64_buf
          @i64_buf = nil
          @i64_ptr = Pointer(Int64).null
          Arrow::Int64Array.new(trim_buf(b, row_count * sizeof(Int64)), row_count, validity, @data_type)
        elsif b = @f32_buf
          @f32_buf = nil
          @f32_ptr = Pointer(Float32).null
          Arrow::Float32Array.new(trim_buf(b, row_count * sizeof(Float32)), row_count, validity, @data_type)
        elsif b = @f64_buf
          @f64_buf = nil
          @f64_ptr = Pointer(Float64).null
          Arrow::Float64Array.new(trim_buf(b, row_count * sizeof(Float64)), row_count, validity, @data_type)
        elsif b = @dec_buf
          @dec_buf = nil
          @dec_ptr = Pointer(Int128).null
          Arrow::Decimal128Array.new(trim_buf(b, row_count * sizeof(Int128)), row_count, validity, @data_type)
        elsif vb_views = @views_buf
          @views_buf = nil
          @views_ptr = Pointer(Arrow::StringView).null
          if cur = @cur_data_buf
            @cur_data_buf = nil
            @cur_data_ptr = Pointer(UInt8).null
            if @cur_data_off == 0
              cur.release
            elsif @cur_data_off < @cur_data_cap
              sliced = cur.slice(0, @cur_data_off)
              cur.release
              @data_bufs << sliced
            else
              @data_bufs << cur
            end
          end
          blocks = @data_bufs
          @data_bufs = [] of Arrow::AlignedBuffer
          views = trim_buf(vb_views, row_count * sizeof(Arrow::StringView))
          if @is_binary
            Arrow::BinaryViewArray.new(views, blocks, row_count, validity)
          else
            Arrow::Utf8ViewArray.new(views, blocks, row_count, validity)
          end
        else
          validity.try(&.release)
          Arrow::NullColumnArray.new(row_count)
        end
      end

      @[AlwaysInline]
      private def trim_buf(buf : Arrow::AlignedBuffer, exact_bytes : Int32) : Arrow::AlignedBuffer
        if exact_bytes.to_i64 < buf.byte_length
          sliced = buf.slice(0, exact_bytes)
          buf.release
          sliced
        else
          buf
        end
      end

      def release : Nil
        if b = @val_buf
          @val_buf = nil
          @val_ptr = Pointer(UInt8).null
          b.release
        end
        if b = @bool_buf
          @bool_buf = nil
          @bool_ptr = Pointer(UInt8).null
          b.release
        end
        if b = @i32_buf
          @i32_buf = nil
          @i32_ptr = Pointer(Int32).null
          b.release
        end
        if b = @i64_buf
          @i64_buf = nil
          @i64_ptr = Pointer(Int64).null
          b.release
        end
        if b = @f32_buf
          @f32_buf = nil
          @f32_ptr = Pointer(Float32).null
          b.release
        end
        if b = @f64_buf
          @f64_buf = nil
          @f64_ptr = Pointer(Float64).null
          b.release
        end
        if b = @dec_buf
          @dec_buf = nil
          @dec_ptr = Pointer(Int128).null
          b.release
        end
        if b = @views_buf
          @views_buf = nil
          @views_ptr = Pointer(Arrow::StringView).null
          b.release
        end
        if b = @cur_data_buf
          @cur_data_buf = nil
          @cur_data_ptr = Pointer(UInt8).null
          b.release
        end
        @data_bufs.each(&.release)
        @data_bufs.clear
      end
    end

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
      # Source `Arrow::Schema` for incoming record batches.
      getter arrow_schema : Arrow::Schema
      # Target Avro record `Schema` written into the OCF header.
      getter avro_schema : Schema
      # OCF block compression codec used for output blocks.
      getter codec : OcfCodec
      # Total number of Arrow rows written so far.
      getter rows_written : Int64 = 0_i64

      @ocf : OcfWriter
      @raw_buf : Bytes
      @raw_pos : Int32 = 0
      @block_rows : Int32
      @field_plans : ::Array({Schema, Bool, UInt8, UInt8}) # {value_schema, nullable_union, null_tag_byte, val_tag_byte}

      # Creates a streaming `AvroWriter` targeting `io` for `arrow_schema`.
      #
      # If `avro_schema` is omitted, it is derived automatically via `ArrowSchemaMapper.from_arrow`.
      def initialize(
        io : IO,
        @arrow_schema : Arrow::Schema,
        @codec : OcfCodec = OcfCodec::Deflate,
        avro_schema : Schema? = nil,
        @block_rows : Int32 = 4096,
        metadata : Hash(::String, ::String | Bytes)? = nil,
      )
        @avro_schema = avro_schema || ArrowSchemaMapper.from_arrow(@arrow_schema)
        @ocf = OcfWriter.new(io, @avro_schema, codec: @codec, metadata: metadata)
        @raw_buf = Bytes.new(131_072)
        @field_plans = @avro_schema.fields.map do |f|
          if f.schema.nullable_union?
            null_i = f.schema.branches[0].kind.null? ? 0 : 1
            val_i = 1 - null_i
            # Zigzag encoding of 0 is 0x00, zigzag encoding of 1 is 0x02
            {f.schema.branches[val_i], true, (null_i << 1).to_u8, (val_i << 1).to_u8}
          else
            {f.schema, false, 0_u8, 0_u8}
          end
        end
      end

      # Encodes all active rows of `batch` (honoring any selection vector) into
      # OCF blocks and returns the number of rows written.
      def write_batch(batch : Arrow::RecordBatch) : Int64
        n_rows = batch.row_count
        return 0_i64 if n_rows == 0

        sel = batch.selection
        n_cols = batch.column_count
        cols = batch.columns

        written_in_block = 0_i64
        @raw_pos = 0

        logical_row = 0
        while logical_row < n_rows
          phys_row = sel ? sel[logical_row].to_i32 : logical_row
          ci = 0
          while ci < n_cols
            col = cols[ci]
            val_schema, is_nullable, null_tag, val_tag = @field_plans[ci]
            if is_nullable
              if col.null?(phys_row)
                ensure_raw_space(1)
                @raw_buf.to_unsafe[@raw_pos] = null_tag
                @raw_pos += 1
              else
                ensure_raw_space(1)
                @raw_buf.to_unsafe[@raw_pos] = val_tag
                @raw_pos += 1
                write_column_value_raw(col, phys_row, val_schema)
              end
            else
              write_column_value_raw(col, phys_row, val_schema)
            end
            ci += 1
          end

          written_in_block += 1_i64
          if written_in_block >= @block_rows
            @ocf.write_raw_block(written_in_block, @raw_buf[0, @raw_pos])
            @raw_pos = 0
            @rows_written += written_in_block
            written_in_block = 0_i64
          end
          logical_row += 1
        end

        if written_in_block > 0_i64
          @ocf.write_raw_block(written_in_block, @raw_buf[0, @raw_pos])
          @raw_pos = 0
          @rows_written += written_in_block
        end

        n_rows.to_i64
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

      @[AlwaysInline]
      private def ensure_raw_space(additional : Int32) : Nil
        needed = @raw_pos + additional
        return if needed <= @raw_buf.size
        new_cap = Math.max(@raw_buf.size * 2, needed)
        nb = Bytes.new(new_cap)
        Intrinsics.memcpy(nb.to_unsafe.as(Void*), @raw_buf.to_unsafe.as(Void*), @raw_pos.to_u64, false) if @raw_pos > 0
        @raw_buf = nb
      end

      @[AlwaysInline]
      private def write_uvarint64_raw(v : UInt64) : Nil
        ensure_raw_space(10)
        p = @raw_buf.to_unsafe + @raw_pos
        n = v
        while n >= 0x80_u64
          p.value = ((n & 0x7F_u64) | 0x80_u64).to_u8
          p += 1
          n >>= 7
        end
        p.value = n.to_u8
        @raw_pos = (p + 1 - @raw_buf.to_unsafe).to_i32
      end

      @[AlwaysInline]
      private def write_zigzag_int_raw(value : Int32) : Nil
        u = ((value.to_u32! << 1) ^ (value >> 31).to_u32!).to_u64
        write_uvarint64_raw(u)
      end

      @[AlwaysInline]
      private def write_zigzag_long_raw(value : Int64) : Nil
        u = ((value.to_u64! << 1) ^ (value >> 63).to_u64!)
        write_uvarint64_raw(u)
      end

      @[AlwaysInline]
      private def write_column_value_raw(col : Arrow::ColumnArray, row : Int32, avro_s : Schema) : Nil
        case col
        when Arrow::NullColumnArray
          nil
        when Arrow::BooleanArray
          ensure_raw_space(1)
          @raw_buf.to_unsafe[@raw_pos] = col.raw_value(row) ? 1_u8 : 0_u8
          @raw_pos += 1
        when Arrow::Int8Array
          write_zigzag_int_raw(col.raw_value(row).to_i32)
        when Arrow::Int16Array
          write_zigzag_int_raw(col.raw_value(row).to_i32)
        when Arrow::Int32Array
          if avro_s.kind.long?
            write_zigzag_long_raw(col.raw_value(row).to_i64)
          else
            write_zigzag_int_raw(col.raw_value(row))
          end
        when Arrow::Int64Array
          write_zigzag_long_raw(col.raw_value(row))
        when Arrow::UInt8Array
          write_zigzag_int_raw(col.raw_value(row).to_i32)
        when Arrow::UInt16Array
          write_zigzag_int_raw(col.raw_value(row).to_i32)
        when Arrow::UInt32Array
          write_zigzag_long_raw(col.raw_value(row).to_i64)
        when Arrow::UInt64Array
          write_zigzag_long_raw(col.raw_value(row).to_i64!)
        when Arrow::Float32Array
          ensure_raw_space(4)
          f32_v : Float32 = col.raw_value(row)
          {% if flag?(:big_endian) %}
            IO::ByteFormat::LittleEndian.encode(f32_v, @raw_buf[@raw_pos, 4])
          {% else %}
            Intrinsics.memcpy((@raw_buf.to_unsafe + @raw_pos).as(Void*), pointerof(f32_v).as(Void*), 4_u64, false)
          {% end %}
          @raw_pos += 4
        when Arrow::Float64Array
          ensure_raw_space(8)
          f64_v : Float64 = col.raw_value(row)
          {% if flag?(:big_endian) %}
            IO::ByteFormat::LittleEndian.encode(f64_v, @raw_buf[@raw_pos, 8])
          {% else %}
            Intrinsics.memcpy((@raw_buf.to_unsafe + @raw_pos).as(Void*), pointerof(f64_v).as(Void*), 8_u64, false)
          {% end %}
          @raw_pos += 8
        when Arrow::Utf8ViewArray
          raw = col.raw_bytes(row)
          write_zigzag_long_raw(raw.size.to_i64)
          unless raw.empty?
            ensure_raw_space(raw.size)
            Intrinsics.memcpy((@raw_buf.to_unsafe + @raw_pos).as(Void*), raw.to_unsafe.as(Void*), raw.size.to_u64, false)
            @raw_pos += raw.size
          end
        when Arrow::BinaryViewArray
          raw = col.raw_bytes(row)
          unless avro_s.kind.fixed?
            write_zigzag_long_raw(raw.size.to_i64)
          end
          unless raw.empty?
            ensure_raw_space(raw.size)
            Intrinsics.memcpy((@raw_buf.to_unsafe + @raw_pos).as(Void*), raw.to_unsafe.as(Void*), raw.size.to_u64, false)
            @raw_pos += raw.size
          end
        when Arrow::Decimal128Array
          unscaled = col.values_ptr[row]
          bytes = avro_s.kind.fixed? ? LogicalTypes.encode_decimal(unscaled, fixed_size: avro_s.fixed_size) : LogicalTypes.encode_decimal(unscaled)
          unless avro_s.kind.fixed?
            write_zigzag_long_raw(bytes.size.to_i64)
          end
          unless bytes.empty?
            ensure_raw_space(bytes.size)
            Intrinsics.memcpy((@raw_buf.to_unsafe + @raw_pos).as(Void*), bytes.to_unsafe.as(Void*), bytes.size.to_u64, false)
            @raw_pos += bytes.size
          end
        else
          raise CodecError.new("Unsupported Arrow column type for AvroWriter: #{col.class}")
        end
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
      # Source Avro record schema parsed from the OCF file header.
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
      protected getter ocf : OcfReader

      @ocf : OcfReader
      @pool : Arrow::MemoryPool
      @batch_size : Int32
      @proj_indices : ::Array(Int32)
      @field_plans : ::Array(FieldPlan)

      # Opens an Avro OCF stream on `io` for Arrow batch decoding with optional
      # column `projection` and target `batch_size`.
      def initialize(
        io : IO,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @projection : ::Array(Int32)? = nil,
        @batch_size : Int32 = 8192,
      )
        @ocf = OcfReader.new(io)
        @avro_schema = @ocf.schema
        @full_schema = ArrowSchemaMapper.to_arrow(@avro_schema)
        @proj_indices = @projection || (0...@full_schema.size).to_a
        @output_schema = @projection ? @full_schema.project(@proj_indices) : @full_schema

        field_to_proj = ::Array(Int32).new(@full_schema.size, -1)
        @proj_indices.each_with_index do |fi, out_i|
          field_to_proj[fi] = out_i
        end

        @field_plans = @avro_schema.fields.map_with_index do |f, fi|
          out_i = field_to_proj[fi]
          raw_s = f.schema
          if raw_s.nullable_union?
            null_i = raw_s.branches[0].kind.null? ? 0 : 1
            inner_s = raw_s.branches[1 - null_i]
            kind = classify_schema_kind(inner_s)
            FieldPlan.new(kind, true, null_i, out_i, inner_s.fixed_size, inner_s, raw_s)
          else
            kind = classify_schema_kind(raw_s)
            FieldPlan.new(kind, false, -1, out_i, raw_s.fixed_size, raw_s, raw_s)
          end
        end
      end

      private def classify_schema_kind(s : Schema) : FastFieldKind
        case s.kind
        when .null?    then FastFieldKind::Null
        when .boolean? then FastFieldKind::Boolean
        when .int?     then FastFieldKind::Int32
        when .long?    then FastFieldKind::Int64
        when .float?   then FastFieldKind::Float32
        when .double?  then FastFieldKind::Float64
        when .string?  then FastFieldKind::String
        when .enum?    then FastFieldKind::Enum
        when .bytes?
          s.logical_type == "decimal" ? FastFieldKind::DecimalBytes : FastFieldKind::Bytes
        when .fixed?
          s.logical_type == "decimal" ? FastFieldKind::DecimalFixed : FastFieldKind::Fixed
        else
          FastFieldKind::Fallback
        end
      end

      # Decodes and yields `Arrow::RecordBatch`es of up to `#batch_size` rows,
      # stopping after `fetch` total rows if specified. Caller owns and must
      # `#release` each yielded batch.
      def each_batch(fetch : Int64? = nil, & : Arrow::RecordBatch ->) : Nil
        emitted = 0_i64
        plans = @field_plans
        n_fields = plans.size
        n_out = @proj_indices.size

        builders : ::Array(DirectColumnBuilder)? = nil
        cur_rows = 0

        begin
          @ocf.each_block_scratch do |block_count, payload|
            break if fetch && emitted >= fetch
            p = payload.to_unsafe
            p_end = p + payload.size
            remaining_in_block = block_count

            while remaining_in_block > 0_i64
              if f = fetch
                left = f - (emitted + cur_rows)
                break if left <= 0_i64
                take = Math.min(Math.min(remaining_in_block, (@batch_size - cur_rows).to_i64), left).to_i32
              else
                take = Math.min(remaining_in_block, (@batch_size - cur_rows).to_i64).to_i32
              end

              if builders.nil?
                init_cap = Math.min(@batch_size, Math.max(take, 1))
                builders = create_builders(init_cap)
              else
                needed = cur_rows + take
                builders.not_nil!.each(&.ensure_capacity(needed, cur_rows))
              end

              b_ref = builders.not_nil!
              p = decode_rows_into(p, p_end, b_ref, cur_rows, cur_rows + take)
              cur_rows += take
              remaining_in_block -= take.to_i64

              if cur_rows >= @batch_size
                batch = build_batch(b_ref, cur_rows)
                builders = nil
                emitted += cur_rows.to_i64
                cur_rows = 0
                yield batch
              end
            end
          end

          if cur_rows > 0 && (b_ref = builders)
            batch = build_batch(b_ref, cur_rows)
            builders = nil
            emitted += cur_rows.to_i64
            cur_rows = 0
            yield batch
          end
        rescue ex
          builders.try(&.each(&.release))
          raise ex
        end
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

      @[AlwaysInline]
      private def read_uvarint64_ptr(p : Pointer(UInt8), p_end : Pointer(UInt8)) : {UInt64, Pointer(UInt8)}
        raise CodecError.new("Unexpected EOF reading Avro varint") if p >= p_end
        b0 = p.value
        return {b0.to_u64, p + 1} if b0 < 0x80_u8
        result = (b0 & 0x7F_u8).to_u64
        shift = 7
        cur = p + 1
        loop do
          raise CodecError.new("Unexpected EOF reading Avro varint") if cur >= p_end
          b = cur.value
          cur += 1
          result |= ((b & 0x7F_u8).to_u64 << shift)
          return {result, cur} if b < 0x80_u8
          shift += 7
          raise CodecError.new("Avro varint overflow") if shift >= 64
        end
      end

      @[AlwaysInline]
      private def read_zigzag_long_ptr(p : Pointer(UInt8), p_end : Pointer(UInt8)) : {Int64, Pointer(UInt8)}
        u, np = read_uvarint64_ptr(p, p_end)
        {((u >> 1).to_i64!) ^ -((u & 1_u64).to_i64!), np}
      end

      @[AlwaysInline]
      private def read_zigzag_int_ptr(p : Pointer(UInt8), p_end : Pointer(UInt8)) : {Int32, Pointer(UInt8)}
        u, np = read_uvarint64_ptr(p, p_end)
        raise CodecError.new("Avro zigzag int out of 32-bit range") if u > UInt32::MAX.to_u64
        u32 = u.to_u32
        {((u32 >> 1).to_i32!) ^ -((u32 & 1_u32).to_i32!), np}
      end

      @[AlwaysInline]
      private def read_union_branch_ptr(p : Pointer(UInt8), p_end : Pointer(UInt8)) : {Int32, Pointer(UInt8)}
        raise CodecError.new("Unexpected EOF reading Avro union index") if p >= p_end
        b0 = p.value
        if b0 < 0x80_u8
          return {(b0 >> 1).to_i32, p + 1} if (b0 & 1_u8) == 0_u8
        end
        v, np = read_zigzag_long_ptr(p, p_end)
        {v.to_i32, np}
      end

      @[AlwaysInline]
      private def decode_field_ptr(
        p : Pointer(UInt8),
        p_end : Pointer(UInt8),
        plan : FieldPlan,
        builder : DirectColumnBuilder,
        row : Int32,
      ) : Pointer(UInt8)
        if plan.nullable_union?
          bidx, p = read_union_branch_ptr(p, p_end)
          if bidx == plan.null_branch_idx
            builder.set_null(row)
            return p
          end
        end

        case plan.kind
        when FastFieldKind::Int64
          i64_val, p = read_zigzag_long_ptr(p, p_end)
          builder.set_i64(row, i64_val)
          p
        when FastFieldKind::Int32
          i32_val, p = read_zigzag_int_ptr(p, p_end)
          builder.set_i32(row, i32_val)
          p
        when FastFieldKind::Float64
          raise CodecError.new("Unexpected EOF reading Avro double") if p + 8 > p_end
          f64_val : Float64 = 0.0_f64
          {% if flag?(:big_endian) %}
            f64_val = IO::ByteFormat::LittleEndian.decode(Float64, Bytes.new(p, 8))
          {% else %}
            Intrinsics.memcpy(pointerof(f64_val).as(Void*), p.as(Void*), 8_u64, false)
          {% end %}
          builder.set_f64(row, f64_val)
          p + 8
        when FastFieldKind::Float32
          raise CodecError.new("Unexpected EOF reading Avro float") if p + 4 > p_end
          f32_val : Float32 = 0.0_f32
          {% if flag?(:big_endian) %}
            f32_val = IO::ByteFormat::LittleEndian.decode(Float32, Bytes.new(p, 4))
          {% else %}
            Intrinsics.memcpy(pointerof(f32_val).as(Void*), p.as(Void*), 4_u64, false)
          {% end %}
          builder.set_f32(row, f32_val)
          p + 4
        when FastFieldKind::Boolean
          raise CodecError.new("Unexpected EOF reading Avro boolean") if p >= p_end
          builder.set_bool(row, p.value != 0_u8)
          p + 1
        when FastFieldKind::String, FastFieldKind::Bytes
          len64, p = read_zigzag_long_ptr(p, p_end)
          raise CodecError.new("Negative Avro string/bytes length: #{len64}") if len64 < 0
          slen = len64.to_i32
          raise CodecError.new("Unexpected EOF reading Avro string/bytes") if p + slen > p_end
          builder.set_bytes_ptr(row, p, slen)
          p + slen
        when FastFieldKind::Fixed
          fsz = plan.fixed_size
          raise CodecError.new("Unexpected EOF reading Avro fixed(#{fsz})") if p + fsz > p_end
          builder.set_bytes_ptr(row, p, fsz)
          p + fsz
        when FastFieldKind::Enum
          idx, p = read_zigzag_int_ptr(p, p_end)
          syms = plan.schema.symbols
          raise CodecError.new("Enum index #{idx} out of bounds") if idx < 0 || idx >= syms.size
          sym = syms[idx]
          builder.set_bytes_ptr(row, sym.to_unsafe, sym.bytesize)
          p
        when FastFieldKind::DecimalBytes
          len64, p = read_zigzag_long_ptr(p, p_end)
          raise CodecError.new("Negative Avro decimal bytes length: #{len64}") if len64 < 0
          slen = len64.to_i32
          raise CodecError.new("Unexpected EOF reading Avro decimal bytes") if p + slen > p_end
          builder.set_dec128(row, LogicalTypes.decode_decimal(p, slen))
          p + slen
        when FastFieldKind::DecimalFixed
          fsz = plan.fixed_size
          raise CodecError.new("Unexpected EOF reading Avro decimal fixed(#{fsz})") if p + fsz > p_end
          builder.set_dec128(row, LogicalTypes.decode_decimal(p, fsz))
          p + fsz
        when FastFieldKind::Null
          builder.set_null(row)
          p
        else
          rem = (p_end - p).to_i32
          mem = IO::Memory.new(Bytes.new(p, rem), writable: false)
          val = BinaryDecoder.read(mem, plan.schema)
          if val.nil?
            builder.set_null(row)
          else
            s = val.to_s
            builder.set_bytes_ptr(row, s.to_unsafe, s.bytesize)
          end
          p + mem.pos
        end
      end

      @[AlwaysInline]
      private def skip_field_ptr(
        p : Pointer(UInt8),
        p_end : Pointer(UInt8),
        plan : FieldPlan,
      ) : Pointer(UInt8)
        if plan.nullable_union?
          bidx, p = read_union_branch_ptr(p, p_end)
          return p if bidx == plan.null_branch_idx
        end

        case plan.kind
        when FastFieldKind::Null
          p
        when FastFieldKind::Boolean
          raise CodecError.new("Unexpected EOF skipping Avro boolean") if p >= p_end
          p + 1
        when FastFieldKind::Int32, FastFieldKind::Int64, FastFieldKind::Enum
          _, p = read_uvarint64_ptr(p, p_end)
          p
        when FastFieldKind::Float32
          raise CodecError.new("Unexpected EOF skipping Avro float") if p + 4 > p_end
          p + 4
        when FastFieldKind::Float64
          raise CodecError.new("Unexpected EOF skipping Avro double") if p + 8 > p_end
          p + 8
        when FastFieldKind::String, FastFieldKind::Bytes, FastFieldKind::DecimalBytes
          len64, p = read_zigzag_long_ptr(p, p_end)
          raise CodecError.new("Negative Avro length while skipping: #{len64}") if len64 < 0
          raise CodecError.new("Unexpected EOF skipping Avro bytes") if p + len64 > p_end
          p + len64
        when FastFieldKind::Fixed, FastFieldKind::DecimalFixed
          fsz = plan.fixed_size
          raise CodecError.new("Unexpected EOF skipping Avro fixed(#{fsz})") if p + fsz > p_end
          p + fsz
        else
          rem = (p_end - p).to_i32
          mem = IO::Memory.new(Bytes.new(p, rem), writable: false)
          BinaryDecoder.skip(mem, plan.schema)
          p + mem.pos
        end
      end

      # :nodoc:
      protected def create_builders(capacity : Int32) : ::Array(DirectColumnBuilder)
        b_arr = ::Array(DirectColumnBuilder).new(@proj_indices.size)
        begin
          @proj_indices.each do |fi|
            b_arr << DirectColumnBuilder.new(@full_schema[fi].data_type, @full_schema[fi].nullable?, capacity, @pool)
          end
          b_arr
        rescue ex
          b_arr.each(&.release)
          raise ex
        end
      end

      # :nodoc:
      protected def decode_rows_into(
        p : Pointer(UInt8),
        p_end : Pointer(UInt8),
        builders : ::Array(DirectColumnBuilder),
        start_row : Int32,
        end_row : Int32,
      ) : Pointer(UInt8)
        plans = @field_plans
        n_fields = plans.size
        row = start_row
        while row < end_row
          fi = 0
          while fi < n_fields
            plan = plans[fi]
            out_i = plan.out_col
            if out_i >= 0
              p = decode_field_ptr(p, p_end, plan, builders[out_i], row)
            else
              p = skip_field_ptr(p, p_end, plan)
            end
            fi += 1
          end
          row += 1
        end
        p
      end

      # :nodoc:
      protected def finish_builders(builders : ::Array(DirectColumnBuilder), row_count : Int32) : Arrow::RecordBatch
        build_batch(builders, row_count)
      end

      private def build_batch(builders : ::Array(DirectColumnBuilder), row_count : Int32) : Arrow::RecordBatch
        cols = ::Array(Arrow::ColumnArray).new(builders.size)
        begin
          builders.each { |b| cols << b.finish(row_count) }
          Arrow::RecordBatch.new(@output_schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          builders.each(&.release)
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
      @metrics : Arrow::Stats::ReadMetrics?
      @cur_payload : Bytes = Bytes.empty
      @cur_ptr : Pointer(UInt8) = Pointer(UInt8).null
      @cur_end : Pointer(UInt8) = Pointer(UInt8).null
      @remaining_in_block : Int64 = 0_i64
      @closed : Bool = false

      # Wraps an `AvroBatchReader` as a pull-based `Arrow::BatchStream`.
      def initialize(
        @reader : AvroBatchReader,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
      )
        @schema = @reader.output_schema
      end

      # Decodes and returns the next `Arrow::RecordBatch`, or `nil` at EOF or
      # after `#close`. Caller owns and must `#release` each returned batch.
      def next_batch : Arrow::RecordBatch?
        return nil if @closed

        batch_size = @reader.batch_size
        builders : ::Array(DirectColumnBuilder)? = nil
        cur_rows = 0

        begin
          while cur_rows < batch_size
            if @remaining_in_block == 0_i64
              res = @reader.ocf.next_block_scratch
              break unless res
              @metrics.try(&.record_row_group_read)
              @remaining_in_block = res[0]
              @cur_payload = res[1]
              @cur_ptr = @cur_payload.to_unsafe
              @cur_end = @cur_ptr + @cur_payload.size
              next if @remaining_in_block == 0_i64
            end

            take = Math.min(@remaining_in_block, (batch_size - cur_rows).to_i64).to_i32

            if builders.nil?
              init_cap = Math.min(batch_size, Math.max(take, 1))
              builders = @reader.create_builders(init_cap)
            else
              builders.not_nil!.each(&.ensure_capacity(cur_rows + take, cur_rows))
            end

            b_ref = builders.not_nil!
            @cur_ptr = @reader.decode_rows_into(@cur_ptr, @cur_end, b_ref, cur_rows, cur_rows + take)
            cur_rows += take
            @remaining_in_block -= take.to_i64
          end

          if cur_rows > 0 && (b_ref = builders)
            batch = @reader.finish_builders(b_ref, cur_rows)
            builders = nil
            return batch
          end

          close
          nil
        rescue ex
          builders.try(&.each(&.release))
          close
          raise ex
        end
      end

      # Marks the batch stream closed so subsequent `#next_batch` calls return `nil`.
      def close : Nil
        @closed = true
      end
    end
  end
end
