require "./schema"

module Arrow
  module Avro
    # Explicit branch wrapper for ambiguous multi-branch Avro unions.
    #
    # Use `UnionValue` when a union contains multiple branches that map to the
    # same Crystal type (for example, two different `record` or `fixed` schemas).
    #
    # ```
    # union = Arrow::Avro::Schema.union([Arrow::Avro::Schema.null, Arrow::Avro::Schema.string])
    # wrapped = Arrow::Avro::UnionValue.new(1, "hello")
    # bytes = Arrow::Avro::BinaryEncoder.encode(union, wrapped)
    # Arrow::Avro::BinaryDecoder.decode(union, bytes) # => "hello"
    # ```
    class UnionValue
      # Zero-based index of the selected branch in the target union schema.
      getter branch_index : Int32
      # Underlying Avro value to encode for the selected branch.
      getter value : Value

      # Creates a `UnionValue` binding `value` to `branch_index`.
      def initialize(@branch_index : Int32, @value : Value)
      end

      # Returns `true` if `other` has the same `#branch_index` and `#value`.
      def ==(other : UnionValue) : Bool
        @branch_index == other.branch_index && @value == other.value
      end
    end

    # Dynamic Crystal representation of any decoded or encodable Avro 1.11 value.
    #
    # Maps Avro types to Crystal types as follows:
    # - `null` -> `Nil`
    # - `boolean` -> `Bool`
    # - `int` -> `Int32`
    # - `long` -> `Int64`
    # - `float` -> `Float32`
    # - `double` -> `Float64`
    # - `bytes` / `fixed` -> `Bytes`
    # - `string` / `enum` -> `String`
    # - `array` -> `Array(Value)`
    # - `map` / `record` -> `Hash(String, Value)`
    # - explicit union branch -> `UnionValue`
    alias Value = Nil | Bool | Int32 | Int64 | Float32 | Float64 | Bytes | ::String | ::Array(Value) | Hash(::String, Value) | UnionValue

    # Helpers for Avro 1.11 logical types (`date`, `timestamp-millis`,
    # `timestamp-micros`, `uuid`, `decimal`).
    #
    # ```
    # days = Arrow::Avro::LogicalTypes.encode_date(Time.utc(2026, 7, 15))
    # Arrow::Avro::LogicalTypes.decode_date(days) # => 2026-07-15 00:00:00 UTC
    #
    # raw = Arrow::Avro::LogicalTypes.encode_decimal(12345_i128)
    # Arrow::Avro::LogicalTypes.decode_decimal(raw) # => 12345_i128
    # ```
    module LogicalTypes
      extend self

      # Unix epoch (`1970-01-01 00:00:00 UTC`) used as the reference origin for
      # Avro date and timestamp logical types.
      EPOCH = Time.utc(1970, 1, 1)

      # Encodes `time` as days since the Unix epoch (`1970-01-01`) for Avro `date`.
      def encode_date(time : Time) : Int32
        ((time.to_unix) // 86_400_i64).to_i32
      end

      # Decodes Avro `date` `days` since the Unix epoch into a UTC `Time`.
      def decode_date(days : Int32) : Time
        Time.unix(days.to_i64 * 86_400_i64).to_utc
      end

      # Encodes `time` as milliseconds since the Unix epoch for Avro `timestamp-millis`.
      def encode_timestamp_millis(time : Time) : Int64
        time.to_unix_ms
      end

      # Decodes Avro `timestamp-millis` `millis` since the Unix epoch into a UTC `Time`.
      def decode_timestamp_millis(millis : Int64) : Time
        Time.unix_ms(millis).to_utc
      end

      # Encodes `time` as microseconds since the Unix epoch for Avro `timestamp-micros`.
      def encode_timestamp_micros(time : Time) : Int64
        time.to_unix * 1_000_000_i64 + (time.nanosecond // 1_000).to_i64
      end

      # Decodes Avro `timestamp-micros` `micros` since the Unix epoch into a UTC `Time`.
      def decode_timestamp_micros(micros : Int64) : Time
        secs = micros >= 0 ? (micros // 1_000_000_i64) : ((micros - 999_999_i64) // 1_000_000_i64)
        rem_us = (micros - secs * 1_000_000_i64).to_i32
        Time.unix(secs).to_utc + rem_us.microseconds
      end

      # Encodes an unscaled `Int128` as big-endian two's-complement bytes per Avro decimal spec.
      def encode_decimal(unscaled : Int128, fixed_size : Int32? = nil) : Bytes
        u = unscaled.to_u128!
        raw = uninitialized StaticArray(UInt8, 16)
        16.times do |i|
          raw[15 - i] = ((u >> (i * 8)) & 0xFF_u128).to_u8
        end

        if fsz = fixed_size
          raise CodecError.new("Decimal fixed_size must be in 1..16, got #{fsz}") if fsz <= 0 || fsz > 16
          out = Bytes.new(fsz)
          start = 16 - fsz
          fill = unscaled < 0 ? 0xFF_u8 : 0x00_u8
          start.times do |i|
            if raw[i] != fill
              raise CodecError.new("Decimal value #{unscaled} does not fit in #{fsz} bytes")
            end
          end
          if (unscaled >= 0 && (raw[start] & 0x80_u8) != 0_u8) || (unscaled < 0 && (raw[start] & 0x80_u8) == 0_u8)
            raise CodecError.new("Decimal value #{unscaled} sign overflows #{fsz} bytes")
          end
          fsz.times { |i| out[i] = raw[start + i] }
          out
        else
          # Minimal big-endian two's complement representation
          idx = 0
          if unscaled >= 0
            while idx < 15 && raw[idx] == 0x00_u8 && (raw[idx + 1] & 0x80_u8) == 0_u8
              idx += 1
            end
          else
            while idx < 15 && raw[idx] == 0xFF_u8 && (raw[idx + 1] & 0x80_u8) != 0_u8
              idx += 1
            end
          end
          len = 16 - idx
          out = Bytes.new(len)
          len.times { |i| out[i] = raw[idx + i] }
          out
        end
      end

      # Decodes big-endian two's-complement bytes into an unscaled `Int128`.
      @[AlwaysInline]
      def decode_decimal(ptr : Pointer(UInt8), len : Int32) : Int128
        return 0_i128 if len == 0
        raise CodecError.new("Decimal byte length #{len} exceeds 16 bytes for Int128") if len > 16
        neg = (ptr[0] & 0x80_u8) != 0_u8
        acc : UInt128 = neg ? UInt128::MAX : 0_u128
        i = 0
        while i < len
          acc = (acc << 8) | ptr[i].to_u128
          i += 1
        end
        acc.to_i128!
      end

      # Decodes big-endian two's-complement bytes into an unscaled `Int128`.
      @[AlwaysInline]
      def decode_decimal(bytes : Bytes) : Int128
        decode_decimal(bytes.to_unsafe, bytes.size)
      end
    end

    # Low-level Avro 1.11 binary primitive & schema-driven encoder.
    #
    # ```
    # schema = Arrow::Avro::Schema.record("User", [
    #   Arrow::Avro::Field.new("id", Arrow::Avro::Schema.long),
    #   Arrow::Avro::Field.new("name", Arrow::Avro::Schema.string),
    # ])
    # bytes = Arrow::Avro::BinaryEncoder.encode(
    #   schema,
    #   Hash(String, Arrow::Avro::Value){"id" => 42_i64, "name" => "Alice"},
    # )
    # ```
    module BinaryEncoder
      extend self

      # Writes a 32-bit signed integer to `io` using Avro zig-zag varint encoding.
      @[AlwaysInline]
      def write_zigzag_int(io : IO, value : Int32) : Nil
        u = ((value.to_u32! << 1) ^ (value >> 31).to_u32!)
        write_uvarint32(io, u)
      end

      # Writes a 64-bit signed integer to `io` using Avro zig-zag varint encoding.
      @[AlwaysInline]
      def write_zigzag_long(io : IO, value : Int64) : Nil
        u = ((value.to_u64! << 1) ^ (value >> 63).to_u64!)
        write_uvarint64(io, u)
      end

      # Writes an unsigned 32-bit base-128 varint to `io`.
      @[AlwaysInline]
      def write_uvarint32(io : IO, v : UInt32) : Nil
        n = v
        while n >= 0x80_u32
          io.write_byte(((n & 0x7F_u32) | 0x80_u32).to_u8)
          n >>= 7
        end
        io.write_byte(n.to_u8)
      end

      # Writes an unsigned 64-bit base-128 varint to `io`.
      @[AlwaysInline]
      def write_uvarint64(io : IO, v : UInt64) : Nil
        n = v
        while n >= 0x80_u64
          io.write_byte(((n & 0x7F_u64) | 0x80_u64).to_u8)
          n >>= 7
        end
        io.write_byte(n.to_u8)
      end

      # Writes a single-byte Avro boolean (`0x01` for `true`, `0x00` for `false`) to `io`.
      @[AlwaysInline]
      def write_boolean(io : IO, value : Bool) : Nil
        io.write_byte(value ? 1_u8 : 0_u8)
      end

      # Writes a 32-bit IEEE 754 little-endian float to `io`.
      @[AlwaysInline]
      def write_float(io : IO, value : Float32) : Nil
        io.write_bytes(value, IO::ByteFormat::LittleEndian)
      end

      # Writes a 64-bit IEEE 754 little-endian double to `io`.
      @[AlwaysInline]
      def write_double(io : IO, value : Float64) : Nil
        io.write_bytes(value, IO::ByteFormat::LittleEndian)
      end

      # Writes an Avro `bytes` value (zig-zag long byte length followed by raw bytes) to `io`.
      @[AlwaysInline]
      def write_bytes(io : IO, value : Bytes) : Nil
        write_zigzag_long(io, value.size.to_i64)
        io.write(value) unless value.empty?
      end

      # Writes an Avro UTF-8 `string` value (zig-zag long byte length followed by UTF-8 bytes) to `io`.
      @[AlwaysInline]
      def write_string(io : IO, value : ::String) : Nil
        slice = value.to_slice
        write_zigzag_long(io, slice.size.to_i64)
        io.write(slice) unless slice.empty?
      end

      # Encodes `value` according to `schema` and returns the resulting Avro binary bytes.
      #
      # When `include_block_size` is `true`, array and map blocks emit negative item
      # counts followed by their byte length so decoders can skip blocks in O(1).
      def encode(schema : Schema, value : Value, include_block_size : Bool = false) : Bytes
        io = IO::Memory.new(64)
        write(io, schema, value, include_block_size)
        io.to_slice
      end

      # Writes `value` encoded according to `schema` directly to `io`.
      #
      # Raises `CodecError` if `value` does not match `schema` or a required record
      # field is missing without a default value.
      def write(io : IO, schema : Schema, value : Value, include_block_size : Bool = false) : Nil
        case schema.kind
        when .null?
          raise CodecError.new("Expected nil for Avro null, got #{value.class}") unless value.nil?
        when .boolean?
          unless value.is_a?(Bool)
            raise CodecError.new("Expected Bool for Avro boolean, got #{value.class}")
          end
          write_boolean(io, value)
        when .int?
          case value
          when Int32 then write_zigzag_int(io, value)
          when Int64 then write_zigzag_int(io, value.to_i32)
          else            raise CodecError.new("Expected Int32 for Avro int, got #{value.class}")
          end
        when .long?
          case value
          when Int64 then write_zigzag_long(io, value)
          when Int32 then write_zigzag_long(io, value.to_i64)
          else            raise CodecError.new("Expected Int64 for Avro long, got #{value.class}")
          end
        when .float?
          case value
          when Float32 then write_float(io, value)
          when Float64 then write_float(io, value.to_f32)
          when Int32   then write_float(io, value.to_f32)
          when Int64   then write_float(io, value.to_f32)
          else              raise CodecError.new("Expected Float32 for Avro float, got #{value.class}")
          end
        when .double?
          case value
          when Float64 then write_double(io, value)
          when Float32 then write_double(io, value.to_f64)
          when Int32   then write_double(io, value.to_f64)
          when Int64   then write_double(io, value.to_f64)
          else              raise CodecError.new("Expected Float64 for Avro double, got #{value.class}")
          end
        when .bytes?
          case value
          when Bytes    then write_bytes(io, value)
          when ::String then write_bytes(io, value.to_slice)
          else               raise CodecError.new("Expected Bytes for Avro bytes, got #{value.class}")
          end
        when .string?
          case value
          when ::String then write_string(io, value)
          when Bytes    then write_bytes(io, value)
          else               raise CodecError.new("Expected String for Avro string, got #{value.class}")
          end
        when .fixed?
          bytes = case value
                  when Bytes    then value
                  when ::String then value.to_slice
                  else               raise CodecError.new("Expected Bytes for Avro fixed #{schema.fullname}, got #{value.class}")
                  end
          unless bytes.size == schema.fixed_size
            raise CodecError.new("Fixed #{schema.fullname} expects #{schema.fixed_size} bytes, got #{bytes.size}")
          end
          io.write(bytes)
        when .enum?
          idx = case value
                when ::String
                  schema.symbols.index(value) ||
                    raise CodecError.new("Unknown enum symbol #{value.inspect} for #{schema.fullname}")
                when Int32
                  raise CodecError.new("Enum index #{value} out of range for #{schema.fullname}") if value < 0 || value >= schema.symbols.size
                  value
                else
                  raise CodecError.new("Expected String or Int32 for Avro enum #{schema.fullname}, got #{value.class}")
                end
          write_zigzag_int(io, idx)
        when .array?
          unless value.is_a?(::Array(Value))
            raise CodecError.new("Expected Array(Value) for Avro array, got #{value.class}")
          end
          items_schema = schema.items.not_nil!
          unless value.empty?
            if include_block_size
              block_io = IO::Memory.new
              value.each { |item| write(block_io, items_schema, item, include_block_size) }
              block_bytes = block_io.to_slice
              write_zigzag_long(io, -value.size.to_i64)
              write_zigzag_long(io, block_bytes.size.to_i64)
              io.write(block_bytes)
            else
              write_zigzag_long(io, value.size.to_i64)
              value.each { |item| write(io, items_schema, item, include_block_size) }
            end
          end
          write_zigzag_long(io, 0_i64)
        when .map?
          unless value.is_a?(Hash(::String, Value))
            raise CodecError.new("Expected Hash(String, Value) for Avro map, got #{value.class}")
          end
          values_schema = schema.values.not_nil!
          unless value.empty?
            if include_block_size
              block_io = IO::Memory.new
              value.each do |k, v|
                write_string(block_io, k)
                write(block_io, values_schema, v, include_block_size)
              end
              block_bytes = block_io.to_slice
              write_zigzag_long(io, -value.size.to_i64)
              write_zigzag_long(io, block_bytes.size.to_i64)
              io.write(block_bytes)
            else
              write_zigzag_long(io, value.size.to_i64)
              value.each do |k, v|
                write_string(io, k)
                write(io, values_schema, v, include_block_size)
              end
            end
          end
          write_zigzag_long(io, 0_i64)
        when .union?
          if value.is_a?(UnionValue)
            bidx = value.branch_index
            raise CodecError.new("Union branch index #{bidx} out of range") if bidx < 0 || bidx >= schema.branches.size
            write_zigzag_long(io, bidx.to_i64)
            write(io, schema.branches[bidx], value.value, include_block_size)
          else
            bidx = match_union_branch(schema, value)
            write_zigzag_long(io, bidx.to_i64)
            write(io, schema.branches[bidx], value, include_block_size)
          end
        when .record?
          unless value.is_a?(Hash(::String, Value))
            raise CodecError.new("Expected Hash(String, Value) for Avro record #{schema.fullname}, got #{value.class}")
          end
          schema.fields.each do |f|
            if value.has_key?(f.name)
              write(io, f.schema, value[f.name], include_block_size)
            elsif f.has_default?
              write(io, f.schema, DefaultValue.materialize(f.schema, f.default), include_block_size)
            else
              raise CodecError.new("Missing required field #{f.name.inspect} for record #{schema.fullname}")
            end
          end
        end
      end

      private def match_union_branch(union_schema : Schema, value : Value) : Int32
        union_schema.branches.each_with_index do |branch, idx|
          return idx if matches_branch?(branch, value)
        end
        raise CodecError.new("Value of type #{value.class} does not match any branch of union #{union_schema.to_json}")
      end

      private def matches_branch?(branch : Schema, value : Value) : Bool
        case branch.kind
        when .null?    then value.nil?
        when .boolean? then value.is_a?(Bool)
        when .int?     then value.is_a?(Int32)
        when .long?    then value.is_a?(Int64)
        when .float?   then value.is_a?(Float32)
        when .double?  then value.is_a?(Float64)
        when .bytes?   then value.is_a?(Bytes)
        when .string?  then value.is_a?(::String)
        when .fixed?   then value.is_a?(Bytes) && value.size == branch.fixed_size
        when .enum?    then value.is_a?(::String) && branch.symbols.includes?(value)
        when .array?   then value.is_a?(::Array(Value))
        when .map?     then value.is_a?(Hash(::String, Value))
        when .record?
          if value.is_a?(Hash(::String, Value))
            branch.fields.all? { |f| value.has_key?(f.name) || f.has_default? }
          else
            false
          end
        else
          false
        end
      end
    end

    # Converts Avro JSON `default` values into Avro `Value` instances.
    #
    # ```
    # val = Arrow::Avro::DefaultValue.materialize(Arrow::Avro::Schema.string, JSON::Any.new("USD"))
    # val # => "USD"
    # ```
    module DefaultValue
      extend self

      # Materializes a JSON `default` value `json_val` according to `schema`.
      #
      # For union schemas, `json_val` is materialized against the first branch per
      # the Avro 1.11 specification. Raises `ResolutionError` if `json_val` is not
      # valid for `schema`.
      def materialize(schema : Schema, json_val : JSON::Any?) : Value
        case schema.kind
        when .null?
          raise ResolutionError.new("Null default must be null") unless json_val.nil? || json_val.raw.nil?
          nil
        when .boolean?
          v = json_val.try(&.as_bool?)
          raise ResolutionError.new("Invalid boolean default: #{json_val.inspect}") if v.nil?
          v
        when .int?
          v = json_val.try(&.as_i?)
          raise ResolutionError.new("Invalid int default: #{json_val.inspect}") if v.nil?
          v
        when .long?
          v = json_val.try(&.as_i64?)
          raise ResolutionError.new("Invalid long default: #{json_val.inspect}") if v.nil?
          v
        when .float?
          v = json_val.try(&.as_f?) || json_val.try(&.as_i64?).try(&.to_f64)
          raise ResolutionError.new("Invalid float default: #{json_val.inspect}") if v.nil?
          v.to_f32
        when .double?
          v = json_val.try(&.as_f?) || json_val.try(&.as_i64?).try(&.to_f64)
          raise ResolutionError.new("Invalid double default: #{json_val.inspect}") if v.nil?
          v
        when .string?
          v = json_val.try(&.as_s?)
          raise ResolutionError.new("Invalid string default: #{json_val.inspect}") if v.nil?
          v
        when .bytes?, .fixed?
          s = json_val.try(&.as_s?)
          raise ResolutionError.new("Invalid bytes/fixed default: #{json_val.inspect}") if s.nil?
          # Per Avro spec, bytes/fixed JSON defaults map each Unicode codepoint 0..255 to a raw byte
          out = Bytes.new(s.size)
          s.each_char_with_index do |ch, i|
            cp = ch.ord
            raise ResolutionError.new("Byte default codepoint > 255: #{cp}") if cp > 255
            out[i] = cp.to_u8
          end
          if schema.kind.fixed? && out.size != schema.fixed_size
            raise ResolutionError.new("Fixed default length #{out.size} != #{schema.fixed_size}")
          end
          out
        when .enum?
          s = json_val.try(&.as_s?)
          raise ResolutionError.new("Invalid enum default: #{json_val.inspect}") if s.nil? || !schema.symbols.includes?(s)
          s
        when .array?
          arr = json_val.try(&.as_a?)
          raise ResolutionError.new("Invalid array default: #{json_val.inspect}") if arr.nil?
          item_s = schema.items.not_nil!
          out = ::Array(Value).new(arr.size)
          arr.each { |el| out << materialize(item_s, el) }
          out
        when .map?
          h = json_val.try(&.as_h?)
          raise ResolutionError.new("Invalid map default: #{json_val.inspect}") if h.nil?
          val_s = schema.values.not_nil!
          out = Hash(::String, Value).new(initial_capacity: h.size)
          h.each { |k, v| out[k] = materialize(val_s, v) }
          out
        when .union?
          # Per Avro spec, default value for a union corresponds to its FIRST branch.
          materialize(schema.branches[0], json_val)
        when .record?
          h = json_val.try(&.as_h?)
          raise ResolutionError.new("Invalid record default: #{json_val.inspect}") if h.nil?
          out = Hash(::String, Value).new(initial_capacity: schema.fields.size)
          schema.fields.each do |f|
            if h.has_key?(f.name)
              out[f.name] = materialize(f.schema, h[f.name])
            elsif f.has_default?
              out[f.name] = materialize(f.schema, f.default)
            else
              raise ResolutionError.new("Record default missing field #{f.name.inspect}")
            end
          end
          out
        else
          raise ResolutionError.new("Unsupported schema kind for default: #{schema.kind}")
        end
      end
    end

    # Low-level Avro 1.11 binary decoder, zero-allocation skipper, and full
    # writer-to-reader schema resolution/evolution engine.
    #
    # ```
    # schema = Arrow::Avro::Schema.int
    # bytes = Arrow::Avro::BinaryEncoder.encode(schema, 42_i32)
    # Arrow::Avro::BinaryDecoder.decode(schema, bytes) # => 42_i32
    #
    # # Schema evolution (int -> long promotion):
    # Arrow::Avro::BinaryDecoder.decode(schema, bytes, reader_schema: Arrow::Avro::Schema.long) # => 42_i64
    # ```
    module BinaryDecoder
      extend self

      # Reads an unsigned 64-bit base-128 varint from `io`.
      #
      # Raises `CodecError` on EOF or varint overflow.
      @[AlwaysInline]
      def read_uvarint64(io : IO) : UInt64
        result = 0_u64
        shift = 0
        loop do
          b = io.read_byte || raise CodecError.new("Unexpected EOF reading Avro varint")
          result |= ((b & 0x7F_u8).to_u64 << shift)
          return result if (b & 0x80_u8) == 0_u8
          shift += 7
          raise CodecError.new("Avro varint overflow") if shift >= 64
        end
      end

      # Reads a zig-zag varint encoded 32-bit signed integer (`int`) from `io`.
      #
      # Raises `CodecError` on EOF or if the value exceeds 32-bit range.
      @[AlwaysInline]
      def read_zigzag_int(io : IO) : Int32
        u = read_uvarint64(io)
        raise CodecError.new("Avro zigzag int out of 32-bit range") if u > UInt32::MAX.to_u64
        u32 = u.to_u32
        ((u32 >> 1).to_i32!) ^ -((u32 & 1_u32).to_i32!)
      end

      # Reads a zig-zag varint encoded 64-bit signed integer (`long`) from `io`.
      @[AlwaysInline]
      def read_zigzag_long(io : IO) : Int64
        u = read_uvarint64(io)
        ((u >> 1).to_i64!) ^ -((u & 1_u64).to_i64!)
      end

      # Reads a single-byte Avro `boolean` from `io`.
      @[AlwaysInline]
      def read_boolean(io : IO) : Bool
        b = io.read_byte || raise CodecError.new("Unexpected EOF reading Avro boolean")
        b != 0_u8
      end

      # Reads a 32-bit IEEE 754 little-endian `float` from `io`.
      @[AlwaysInline]
      def read_float(io : IO) : Float32
        io.read_bytes(Float32, IO::ByteFormat::LittleEndian)
      rescue IO::EOFError
        raise CodecError.new("Unexpected EOF reading Avro float")
      end

      # Reads a 64-bit IEEE 754 little-endian `double` from `io`.
      @[AlwaysInline]
      def read_double(io : IO) : Float64
        io.read_bytes(Float64, IO::ByteFormat::LittleEndian)
      rescue IO::EOFError
        raise CodecError.new("Unexpected EOF reading Avro double")
      end

      # Reads a length-prefixed Avro `bytes` value from `io`.
      def read_bytes(io : IO) : Bytes
        len = read_zigzag_long(io)
        raise CodecError.new("Negative Avro bytes length: #{len}") if len < 0
        return Bytes.empty if len == 0
        buf = Bytes.new(len.to_i32)
        io.read_fully(buf)
        buf
      rescue IO::EOFError
        raise CodecError.new("Unexpected EOF reading Avro bytes")
      end

      # Reads a length-prefixed UTF-8 Avro `string` value from `io`.
      def read_string(io : IO) : ::String
        len = read_zigzag_long(io)
        raise CodecError.new("Negative Avro string length: #{len}") if len < 0
        return "" if len == 0
        ::String.new(len.to_i32) do |ptr|
          io.read_fully(Bytes.new(ptr, len.to_i32))
          {len.to_i32, 0}
        end
      rescue IO::EOFError
        raise CodecError.new("Unexpected EOF reading Avro string")
      end

      # Reads exactly `size` raw bytes for an Avro `fixed` schema from `io`.
      def read_fixed(io : IO, size : Int32) : Bytes
        return Bytes.empty if size == 0
        buf = Bytes.new(size)
        io.read_fully(buf)
        buf
      rescue IO::EOFError
        raise CodecError.new("Unexpected EOF reading Avro fixed(#{size})")
      end

      # Decodes a single Avro `Value` from `data` written with `schema`.
      #
      # When `reader_schema` is provided, applies full Avro 1.11 schema evolution
      # via `#read_resolved`.
      def decode(schema : Schema, data : Bytes, reader_schema : Schema? = nil) : Value
        io = IO::Memory.new(data, writable: false)
        if rs = reader_schema
          read_resolved(io, schema, rs)
        else
          read(io, schema)
        end
      end

      # Reads and decodes a single Avro `Value` conforming to `schema` from `io`.
      def read(io : IO, schema : Schema) : Value
        case schema.kind
        when .null?    then nil
        when .boolean? then read_boolean(io)
        when .int?     then read_zigzag_int(io)
        when .long?    then read_zigzag_long(io)
        when .float?   then read_float(io)
        when .double?  then read_double(io)
        when .bytes?   then read_bytes(io)
        when .string?  then read_string(io)
        when .fixed?   then read_fixed(io, schema.fixed_size)
        when .enum?
          idx = read_zigzag_int(io)
          raise CodecError.new("Enum index #{idx} out of bounds for #{schema.fullname}") if idx < 0 || idx >= schema.symbols.size
          schema.symbols[idx]
        when .array?
          items_schema = schema.items.not_nil!
          out = ::Array(Value).new
          loop do
            count = read_zigzag_long(io)
            break if count == 0_i64
            if count < 0_i64
              count = -count
              _byte_size = read_zigzag_long(io)
            end
            count.times do
              out << read(io, items_schema)
            end
          end
          out
        when .map?
          values_schema = schema.values.not_nil!
          out = Hash(::String, Value).new
          loop do
            count = read_zigzag_long(io)
            break if count == 0_i64
            if count < 0_i64
              count = -count
              _byte_size = read_zigzag_long(io)
            end
            count.times do
              k = read_string(io)
              out[k] = read(io, values_schema)
            end
          end
          out
        when .union?
          idx = read_zigzag_long(io).to_i32
          raise CodecError.new("Union branch index #{idx} out of bounds") if idx < 0 || idx >= schema.branches.size
          read(io, schema.branches[idx])
        when .record?
          out = Hash(::String, Value).new(initial_capacity: schema.fields.size)
          schema.fields.each do |f|
            out[f.name] = read(io, f.schema)
          end
          out
        else
          raise CodecError.new("Unsupported Avro schema kind: #{schema.kind}")
        end
      end

      # Skips a single Avro-encoded value in `io` without allocating intermediate objects.
      def skip(io : IO, schema : Schema) : Nil
        case schema.kind
        when .null?
          nil
        when .boolean?
          skip_bytes(io, 1_i64)
        when .int?, .long?, .enum?
          read_uvarint64(io)
          nil
        when .float?
          skip_bytes(io, 4_i64)
        when .double?
          skip_bytes(io, 8_i64)
        when .bytes?, .string?
          len = read_zigzag_long(io)
          raise CodecError.new("Negative Avro length while skipping: #{len}") if len < 0
          skip_bytes(io, len)
        when .fixed?
          skip_bytes(io, schema.fixed_size.to_i64)
        when .array?
          items_schema = schema.items.not_nil!
          loop do
            count = read_zigzag_long(io)
            break if count == 0_i64
            if count < 0_i64
              byte_size = read_zigzag_long(io)
              raise CodecError.new("Negative Avro array block byte size: #{byte_size}") if byte_size < 0
              skip_bytes(io, byte_size)
            else
              count.times { skip(io, items_schema) }
            end
          end
        when .map?
          values_schema = schema.values.not_nil!
          loop do
            count = read_zigzag_long(io)
            break if count == 0_i64
            if count < 0_i64
              byte_size = read_zigzag_long(io)
              raise CodecError.new("Negative Avro map block byte size: #{byte_size}") if byte_size < 0
              skip_bytes(io, byte_size)
            else
              count.times do
                klen = read_zigzag_long(io)
                raise CodecError.new("Negative map key length: #{klen}") if klen < 0
                skip_bytes(io, klen)
                skip(io, values_schema)
              end
            end
          end
        when .union?
          idx = read_zigzag_long(io).to_i32
          raise CodecError.new("Union index #{idx} out of bounds while skipping") if idx < 0 || idx >= schema.branches.size
          skip(io, schema.branches[idx])
        when .record?
          schema.fields.each { |f| skip(io, f.schema) }
        end
      end

      @[AlwaysInline]
      private def skip_bytes(io : IO, count : Int64) : Nil
        return if count == 0_i64
        if io.is_a?(IO::Memory)
          target = io.pos + count
          raise CodecError.new("Unexpected EOF skipping #{count} bytes") if target > io.bytesize
          io.pos = target.to_i32
        else
          io.skip(count)
        end
      rescue IO::EOFError
        raise CodecError.new("Unexpected EOF skipping #{count} bytes")
      end

      # --- Avro 1.11 Schema Resolution (WriterSchema -> ReaderSchema) ---

      # Reads an Avro value written with `writer` schema from `io` and resolves
      # it into `reader` schema per Avro 1.11 resolution rules.
      #
      # Supports numeric and string/bytes promotions, record field reordering,
      # field aliases, skipping removed fields, materializing defaults for newly
      # added fields, enum default symbols, and union branch matching.
      # Raises `ResolutionError` if `writer` and `reader` are incompatible.
      def read_resolved(io : IO, writer : Schema, reader : Schema) : Value
        # Fast path when identical
        return read(io, writer) if writer.same?(reader)

        # Union cases first per Avro 1.11 resolution rules
        if writer.kind.union?
          w_idx = read_zigzag_long(io).to_i32
          raise CodecError.new("Writer union index #{w_idx} out of bounds") if w_idx < 0 || w_idx >= writer.branches.size
          w_branch = writer.branches[w_idx]
          return read_resolved(io, w_branch, reader)
        end

        if reader.kind.union?
          r_branch = find_compatible_branch(writer, reader) ||
                     raise ResolutionError.new("Writer schema #{writer.kind} cannot resolve into reader union #{reader.to_json}")
          return read_resolved(io, writer, r_branch)
        end

        # Exact kind match
        if writer.kind == reader.kind
          case writer.kind
          when .null?, .boolean?, .int?, .long?, .float?, .double?, .bytes?, .string?
            return read(io, writer)
          when .fixed?
            unless reader.matches_named?(writer) && writer.fixed_size == reader.fixed_size
              raise ResolutionError.new("Incompatible fixed schemas: writer #{writer.fullname}(#{writer.fixed_size}) vs reader #{reader.fullname}(#{reader.fixed_size})")
            end
            return read_fixed(io, writer.fixed_size)
          when .enum?
            unless reader.matches_named?(writer)
              raise ResolutionError.new("Incompatible enum names: writer #{writer.fullname} vs reader #{reader.fullname}")
            end
            w_idx = read_zigzag_int(io)
            raise CodecError.new("Writer enum index #{w_idx} out of bounds") if w_idx < 0 || w_idx >= writer.symbols.size
            sym = writer.symbols[w_idx]
            if reader.symbols.includes?(sym)
              return sym
            elsif def_sym = reader.default_symbol
              return def_sym
            else
              raise ResolutionError.new("Enum symbol #{sym.inspect} missing in reader enum #{reader.fullname} with no default")
            end
          when .array?
            w_items = writer.items.not_nil!
            r_items = reader.items.not_nil!
            result = ::Array(Value).new
            loop do
              count = read_zigzag_long(io)
              break if count == 0_i64
              if count < 0_i64
                count = -count
                _byte_size = read_zigzag_long(io)
              end
              count.times { result << read_resolved(io, w_items, r_items) }
            end
            return result
          when .map?
            w_vals = writer.values.not_nil!
            r_vals = reader.values.not_nil!
            result = Hash(::String, Value).new
            loop do
              count = read_zigzag_long(io)
              break if count == 0_i64
              if count < 0_i64
                count = -count
                _byte_size = read_zigzag_long(io)
              end
              count.times do
                k = read_string(io)
                result[k] = read_resolved(io, w_vals, r_vals)
              end
            end
            return result
          when .record?
            unless reader.matches_named?(writer)
              raise ResolutionError.new("Incompatible record names: writer #{writer.fullname} vs reader #{reader.fullname}")
            end
            return read_resolved_record(io, writer, reader)
          end
        end

        # Type promotions per Avro 1.11 spec
        case {writer.kind, reader.kind}
        when {TypeKind::Int, TypeKind::Long}
          read_zigzag_int(io).to_i64
        when {TypeKind::Int, TypeKind::Float}
          read_zigzag_int(io).to_f32
        when {TypeKind::Int, TypeKind::Double}
          read_zigzag_int(io).to_f64
        when {TypeKind::Long, TypeKind::Float}
          read_zigzag_long(io).to_f32
        when {TypeKind::Long, TypeKind::Double}
          read_zigzag_long(io).to_f64
        when {TypeKind::Float, TypeKind::Double}
          read_float(io).to_f64
        when {TypeKind::String, TypeKind::Bytes}
          read_bytes(io)
        when {TypeKind::Bytes, TypeKind::String}
          read_string(io)
        else
          raise ResolutionError.new("Cannot resolve Avro writer #{writer.kind} to reader #{reader.kind}")
        end
      end

      private def read_resolved_record(io : IO, writer : Schema, reader : Schema) : Hash(::String, Value)
        out = Hash(::String, Value).new(initial_capacity: reader.fields.size)
        seen_reader_fields = Set(::String).new

        writer.fields.each do |wf|
          rf = reader.fields.find { |f| f.matches_name?(wf.name) }
          if rf
            out[rf.name] = read_resolved(io, wf.schema, rf.schema)
            seen_reader_fields << rf.name
          else
            skip(io, wf.schema)
          end
        end

        reader.fields.each do |rf|
          next if seen_reader_fields.includes?(rf.name)
          if rf.has_default?
            out[rf.name] = DefaultValue.materialize(rf.schema, rf.default)
          else
            raise ResolutionError.new("Reader field #{rf.name.inspect} missing from writer record #{writer.fullname} and has no default")
          end
        end

        out
      end

      private def find_compatible_branch(writer : Schema, reader_union : Schema) : Schema?
        # Prefer exact match first, then promotable match
        reader_union.branches.each do |rb|
          if rb.kind == writer.kind
            case rb.kind
            when .record?, .enum?
              return rb if rb.matches_named?(writer)
            when .fixed?
              return rb if rb.matches_named?(writer) && rb.fixed_size == writer.fixed_size
            else
              return rb
            end
          end
        end
        reader_union.branches.each do |rb|
          return rb if promotable?(writer.kind, rb.kind)
        end
        nil
      end

      private def promotable?(w : TypeKind, r : TypeKind) : Bool
        case {w, r}
        when {TypeKind::Int, TypeKind::Long},
             {TypeKind::Int, TypeKind::Float},
             {TypeKind::Int, TypeKind::Double},
             {TypeKind::Long, TypeKind::Float},
             {TypeKind::Long, TypeKind::Double},
             {TypeKind::Float, TypeKind::Double},
             {TypeKind::String, TypeKind::Bytes},
             {TypeKind::Bytes, TypeKind::String}
          true
        else
          false
        end
      end
    end
  end
end
