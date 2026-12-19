require "querious-columnar"
require "object-store"
require "./ocf"

module Querious
  module Avro
    # Maps between Avro 1.11 `Record` schemas and `Querious::Columnar::Schema`.
    module ArrowSchemaMapper
      extend self

      def to_arrow(avro_schema : Schema) : Columnar::Schema
        unless avro_schema.kind.record?
          raise SchemaError.new("Arrow conversion requires a top-level Avro record schema, got #{avro_schema.kind}")
        end
        fields = avro_schema.fields.map do |f|
          dt, nullable = avro_type_to_arrow(f.schema)
          Columnar::Field.new(f.name, dt, nullable: nullable)
        end
        Columnar::Schema.new(fields)
      end

      def avro_type_to_arrow(schema : Schema) : {Columnar::DataType, Bool}
        if schema.nullable_union?
          inner = schema.non_null_branch.not_nil!
          dt, _ = avro_type_to_arrow(inner)
          return {dt, true}
        end

        case schema.kind
        when .null?
          {Columnar::DataType.null, true}
        when .boolean?
          {Columnar::DataType.boolean, false}
        when .int?
          if schema.logical_type == "date"
            {Columnar::DataType.date32, false}
          else
            {Columnar::DataType.int32, false}
          end
        when .long?
          case schema.logical_type
          when "timestamp-millis"
            {Columnar::DataType.timestamp(Columnar::TimeUnit::Millisecond, "UTC"), false}
          when "timestamp-micros"
            {Columnar::DataType.timestamp(Columnar::TimeUnit::Microsecond, "UTC"), false}
          when "timestamp-nanos"
            {Columnar::DataType.timestamp(Columnar::TimeUnit::Nanosecond, "UTC"), false}
          else
            {Columnar::DataType.int64, false}
          end
        when .float?
          {Columnar::DataType.float32, false}
        when .double?
          {Columnar::DataType.float64, false}
        when .string?, .enum?
          {Columnar::DataType.utf8_view, false}
        when .bytes?, .fixed?
          if schema.logical_type == "decimal"
            prec = schema.precision || 38
            scale = schema.scale || 0
            {Columnar::DataType.decimal128(prec, scale), false}
          else
            {Columnar::DataType.binary_view, false}
          end
        when .union?
          # Multi-branch union: fall back to string representation or nullable if contains null
          nullable = schema.branches.any?(&.kind.null?)
          {Columnar::DataType.utf8_view, nullable}
        else
          # Nested record/array/map serialized to JSON string if flattened into Arrow
          {Columnar::DataType.utf8_view, false}
        end
      end

      def from_arrow(arrow_schema : Columnar::Schema, record_name : ::String = "record", namespace : ::String? = nil) : Schema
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

      def arrow_type_to_avro(dt : Columnar::DataType) : Schema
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
          case dt.time_unit || Columnar::TimeUnit::Microsecond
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

    # Internal column builder wrapper managing deterministic `MemoryPool` lifetime.
    private class ColumnAppender
      getter data_type : Columnar::DataType
      getter avro_schema : Schema

      @bool_b : Columnar::BooleanArrayBuilder? = nil
      @i32_b : Columnar::PrimitiveArrayBuilder(Int32)? = nil
      @i64_b : Columnar::PrimitiveArrayBuilder(Int64)? = nil
      @f32_b : Columnar::PrimitiveArrayBuilder(Float32)? = nil
      @f64_b : Columnar::PrimitiveArrayBuilder(Float64)? = nil
      @str_b : Columnar::Utf8ViewArrayBuilder? = nil
      @bin_b : Columnar::BinaryViewArrayBuilder? = nil
      @dec_b : Columnar::Decimal128ArrayBuilder? = nil
      @null_len : Int32 = 0

      def initialize(@avro_schema : Schema, @data_type : Columnar::DataType, capacity : Int32, pool : Columnar::MemoryPool)
        case @data_type.kind
        when .null?
          @null_len = 0
        when .boolean?
          @bool_b = Columnar::BooleanArrayBuilder.new(capacity, pool: pool)
        when .int32?, .date32?
          @i32_b = Columnar::PrimitiveArrayBuilder(Int32).new(capacity, pool: pool, data_type: @data_type)
        when .int64?, .timestamp?
          @i64_b = Columnar::PrimitiveArrayBuilder(Int64).new(capacity, pool: pool, data_type: @data_type)
        when .float32?
          @f32_b = Columnar::PrimitiveArrayBuilder(Float32).new(capacity, pool: pool)
        when .float64?
          @f64_b = Columnar::PrimitiveArrayBuilder(Float64).new(capacity, pool: pool)
        when .utf8_view?
          @str_b = Columnar::Utf8ViewArrayBuilder.new(capacity, pool: pool)
        when .binary_view?
          @bin_b = Columnar::BinaryViewArrayBuilder.new(capacity, pool: pool)
        when .decimal128?
          @dec_b = Columnar::Decimal128ArrayBuilder.new(@data_type, capacity, pool: pool)
        else
          @str_b = Columnar::Utf8ViewArrayBuilder.new(capacity, pool: pool)
        end
      end

      def decode_and_append(io : IO) : Nil
        if @avro_schema.nullable_union?
          bidx = BinaryDecoder.read_zigzag_long(io).to_i32
          branch = @avro_schema.branches[bidx]
          if branch.kind.null?
            append_null
            return
          end
          decode_non_null(io, branch)
        else
          decode_non_null(io, @avro_schema)
        end
      end

      private def decode_non_null(io : IO, s : Schema) : Nil
        case s.kind
        when .null?
          append_null
        when .boolean?
          @bool_b.not_nil!.append(BinaryDecoder.read_boolean(io))
        when .int?
          @i32_b.not_nil!.append(BinaryDecoder.read_zigzag_int(io))
        when .long?
          @i64_b.not_nil!.append(BinaryDecoder.read_zigzag_long(io))
        when .float?
          @f32_b.not_nil!.append(BinaryDecoder.read_float(io))
        when .double?
          @f64_b.not_nil!.append(BinaryDecoder.read_double(io))
        when .string?
          len = BinaryDecoder.read_zigzag_long(io).to_i32
          raise CodecError.new("Negative string length: #{len}") if len < 0
          if len == 0
            @str_b.not_nil!.append_bytes(Bytes.empty)
          elsif io.is_a?(IO::Memory)
            pos = io.pos
            raise CodecError.new("Unexpected EOF reading Avro string") if pos + len > io.bytesize
            @str_b.not_nil!.append_bytes(Bytes.new(io.buffer + pos, len))
            io.pos = pos + len
          else
            buf = Bytes.new(len)
            io.read_fully(buf)
            @str_b.not_nil!.append_bytes(buf)
          end
        when .enum?
          idx = BinaryDecoder.read_zigzag_int(io)
          raise CodecError.new("Enum index #{idx} out of bounds") if idx < 0 || idx >= s.symbols.size
          @str_b.not_nil!.append(s.symbols[idx])
        when .bytes?
          bytes = BinaryDecoder.read_bytes(io)
          if dec = @dec_b
            dec.append(LogicalTypes.decode_decimal(bytes))
          else
            @bin_b.not_nil!.append_bytes(bytes)
          end
        when .fixed?
          bytes = BinaryDecoder.read_fixed(io, s.fixed_size)
          if dec = @dec_b
            dec.append(LogicalTypes.decode_decimal(bytes))
          else
            @bin_b.not_nil!.append_bytes(bytes)
          end
        else
          val = BinaryDecoder.read(io, s)
          if val.nil?
            append_null
          else
            @str_b.not_nil!.append(val.to_s)
          end
        end
      end

      def append_null : Nil
        if b = @bool_b
          b.append_null
        elsif b = @i32_b
          b.append_null
        elsif b = @i64_b
          b.append_null
        elsif b = @f32_b
          b.append_null
        elsif b = @f64_b
          b.append_null
        elsif b = @str_b
          b.append_null
        elsif b = @bin_b
          b.append_null
        elsif b = @dec_b
          b.append_null
        else
          @null_len += 1
        end
      end

      def finish : Columnar::ColumnArray
        if b = @bool_b
          b.finish
        elsif b = @i32_b
          b.finish
        elsif b = @i64_b
          b.finish
        elsif b = @f32_b
          b.finish
        elsif b = @f64_b
          b.finish
        elsif b = @str_b
          b.finish
        elsif b = @bin_b
          b.finish
        elsif b = @dec_b
          b.finish
        else
          len = @null_len
          @null_len = 0
          Columnar::NullColumnArray.new(len)
        end
      end

      def release : Nil
        @bool_b.try(&.release)
        @i32_b.try(&.release)
        @i64_b.try(&.release)
        @f32_b.try(&.release)
        @f64_b.try(&.release)
        @str_b.try(&.release)
        @bin_b.try(&.release)
        @dec_b.try(&.release)
      end
    end

    # Writes `Querious::Columnar::RecordBatch`es to Avro OCF bytes, `IO`, or `ObjectStore`.
    class AvroWriter
      getter arrow_schema : Columnar::Schema
      getter avro_schema : Schema
      getter codec : OcfCodec
      getter rows_written : Int64 = 0_i64

      @ocf : OcfWriter
      @block_buf : IO::Memory
      @block_rows : Int32
      @field_plans : ::Array({Schema, Bool, Int32, Int32}) # {value_schema, nullable_union, null_idx, val_idx}

      def initialize(
        io : IO,
        @arrow_schema : Columnar::Schema,
        @codec : OcfCodec = OcfCodec::Deflate,
        avro_schema : Schema? = nil,
        @block_rows : Int32 = 4096,
        metadata : Hash(::String, ::String | Bytes)? = nil,
      )
        @avro_schema = avro_schema || ArrowSchemaMapper.from_arrow(@arrow_schema)
        @ocf = OcfWriter.new(io, @avro_schema, codec: @codec, metadata: metadata)
        @block_buf = IO::Memory.new(65_536)
        @field_plans = @avro_schema.fields.map do |f|
          if f.schema.nullable_union?
            null_i = f.schema.branches[0].kind.null? ? 0 : 1
            val_i = 1 - null_i
            {f.schema.branches[val_i], true, null_i, val_i}
          else
            {f.schema, false, -1, -1}
          end
        end
      end

      def write_batch(batch : Columnar::RecordBatch) : Int64
        n_rows = batch.row_count
        return 0_i64 if n_rows == 0

        sel = batch.selection
        n_cols = batch.column_count
        cols = batch.columns

        written_in_block = 0_i64
        @block_buf.clear

        n_rows.times do |logical_row|
          phys_row = sel ? sel[logical_row].to_i32 : logical_row
          n_cols.times do |ci|
            col = cols[ci]
            val_schema, is_nullable, null_i, val_i = @field_plans[ci]
            if is_nullable
              if col.null?(phys_row)
                BinaryEncoder.write_zigzag_long(@block_buf, null_i.to_i64)
              else
                BinaryEncoder.write_zigzag_long(@block_buf, val_i.to_i64)
                write_column_value(@block_buf, col, phys_row, val_schema)
              end
            else
              write_column_value(@block_buf, col, phys_row, val_schema)
            end
          end

          written_in_block += 1_i64
          if written_in_block >= @block_rows
            @ocf.write_raw_block(written_in_block, @block_buf.to_slice)
            @block_buf.clear
            @rows_written += written_in_block
            written_in_block = 0_i64
          end
        end

        if written_in_block > 0_i64
          @ocf.write_raw_block(written_in_block, @block_buf.to_slice)
          @block_buf.clear
          @rows_written += written_in_block
        end

        n_rows.to_i64
      end

      def close : Nil
        @ocf.close
      end

      def self.write_batches(
        batches : ::Array(Columnar::RecordBatch),
        schema : Columnar::Schema,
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

      def self.write_to_store(
        store : ::ObjectStore,
        path : ::String,
        batches : ::Array(Columnar::RecordBatch),
        schema : Columnar::Schema,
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
      private def write_column_value(io : IO, col : Columnar::ColumnArray, row : Int32, avro_s : Schema) : Nil
        case col
        when Columnar::NullColumnArray
          nil
        when Columnar::BooleanArray
          BinaryEncoder.write_boolean(io, col.raw_value(row))
        when Columnar::Int8Array
          BinaryEncoder.write_zigzag_int(io, col.raw_value(row).to_i32)
        when Columnar::Int16Array
          BinaryEncoder.write_zigzag_int(io, col.raw_value(row).to_i32)
        when Columnar::Int32Array
          if avro_s.kind.long?
            BinaryEncoder.write_zigzag_long(io, col.raw_value(row).to_i64)
          else
            BinaryEncoder.write_zigzag_int(io, col.raw_value(row))
          end
        when Columnar::Int64Array
          BinaryEncoder.write_zigzag_long(io, col.raw_value(row))
        when Columnar::UInt8Array
          BinaryEncoder.write_zigzag_int(io, col.raw_value(row).to_i32)
        when Columnar::UInt16Array
          BinaryEncoder.write_zigzag_int(io, col.raw_value(row).to_i32)
        when Columnar::UInt32Array
          BinaryEncoder.write_zigzag_long(io, col.raw_value(row).to_i64)
        when Columnar::UInt64Array
          BinaryEncoder.write_zigzag_long(io, col.raw_value(row).to_i64!)
        when Columnar::Float32Array
          BinaryEncoder.write_float(io, col.raw_value(row))
        when Columnar::Float64Array
          BinaryEncoder.write_double(io, col.raw_value(row))
        when Columnar::Utf8ViewArray
          raw = col.raw_bytes(row)
          BinaryEncoder.write_bytes(io, raw)
        when Columnar::BinaryViewArray
          raw = col.raw_bytes(row)
          if avro_s.kind.fixed?
            io.write(raw)
          else
            BinaryEncoder.write_bytes(io, raw)
          end
        when Columnar::Decimal128Array
          unscaled = col.values_ptr[row]
          if avro_s.kind.fixed?
            io.write(LogicalTypes.encode_decimal(unscaled, fixed_size: avro_s.fixed_size))
          else
            BinaryEncoder.write_bytes(io, LogicalTypes.encode_decimal(unscaled))
          end
        else
          raise CodecError.new("Unsupported Arrow column type for AvroWriter: #{col.class}")
        end
      end
    end

    # Streams Avro OCF data into `Querious::Columnar::RecordBatch`es with true
    # projection pushdown (non-projected fields are skipped without decoding or
    # allocating) and deterministic `MemoryPool` cleanup.
    class AvroBatchReader
      getter avro_schema : Schema
      getter full_schema : Columnar::Schema
      getter output_schema : Columnar::Schema
      getter projection : ::Array(Int32)?

      @ocf : OcfReader
      @pool : Columnar::MemoryPool
      @batch_size : Int32
      @proj_indices : ::Array(Int32)
      @field_to_proj : ::Array(Int32) # maps writer field index -> output col index (or -1 if skipped)

      def initialize(
        io : IO,
        @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        @projection : ::Array(Int32)? = nil,
        @batch_size : Int32 = 8192,
      )
        @ocf = OcfReader.new(io)
        @avro_schema = @ocf.schema
        @full_schema = ArrowSchemaMapper.to_arrow(@avro_schema)
        @proj_indices = @projection || (0...@full_schema.size).to_a
        @output_schema = @projection ? @full_schema.project(@proj_indices) : @full_schema

        @field_to_proj = ::Array(Int32).new(@full_schema.size, -1)
        @proj_indices.each_with_index do |fi, out_i|
          @field_to_proj[fi] = out_i
        end
      end

      def each_batch(fetch : Int64? = nil, & : Columnar::RecordBatch ->) : Nil
        emitted = 0_i64
        fields = @avro_schema.fields
        n_fields = fields.size
        n_out = @proj_indices.size

        appenders : ::Array(ColumnAppender)? = nil
        cur_rows = 0

        begin
          @ocf.each_block do |block|
            break if fetch && emitted >= fetch
            bio = IO::Memory.new(block.payload, writable: false)
            block_count = block.object_count

            i = 0_i64
            while i < block_count
              break if fetch && (emitted + cur_rows) >= fetch

              if appenders.nil?
                cap = Math.min(@batch_size, (block_count - i).to_i32)
                if f = fetch
                  rem = (f - emitted).to_i32
                  cap = Math.min(cap, rem) if rem > 0
                end
                cap = Math.max(cap, 1)
                apps = ::Array(ColumnAppender).new(n_out)
                begin
                  @proj_indices.each do |fi|
                    apps << ColumnAppender.new(fields[fi].schema, @full_schema[fi].data_type, cap, @pool)
                  end
                rescue ex
                  apps.each(&.release)
                  raise ex
                end
                appenders = apps
              end

              apps_ref = appenders.not_nil!
              fi = 0
              while fi < n_fields
                out_i = @field_to_proj[fi]
                if out_i >= 0
                  apps_ref[out_i].decode_and_append(bio)
                else
                  BinaryDecoder.skip(bio, fields[fi].schema)
                end
                fi += 1
              end

              cur_rows += 1
              i += 1_i64

              if cur_rows >= @batch_size
                batch = build_batch(apps_ref, cur_rows)
                appenders = nil
                emitted += cur_rows.to_i64
                cur_rows = 0
                yield batch
              end
            end
          end

          if cur_rows > 0 && (apps_ref = appenders)
            batch = build_batch(apps_ref, cur_rows)
            appenders = nil
            emitted += cur_rows.to_i64
            cur_rows = 0
            yield batch
          end
        rescue ex
          appenders.try(&.each(&.release))
          raise ex
        end
      end

      def read_all(fetch : Int64? = nil) : ::Array(Columnar::RecordBatch)
        batches = [] of Columnar::RecordBatch
        begin
          each_batch(fetch: fetch) { |b| batches << b }
          batches
        rescue ex
          batches.each(&.release)
          raise ex
        end
      end

      private def build_batch(appenders : ::Array(ColumnAppender), row_count : Int32) : Columnar::RecordBatch
        cols = ::Array(Columnar::ColumnArray).new(appenders.size)
        begin
          appenders.each { |a| cols << a.finish }
          Columnar::RecordBatch.new(@output_schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          appenders.each(&.release)
          raise ex
        end
      end
    end
  end
end
