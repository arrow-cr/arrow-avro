require "arrow-array"
require "./codecs/raw_buffer"
require "./column_plan"
require "./uuid_text"

module Arrow
  module Avro
    # :nodoc:
    # Writes the values of one Arrow column as values of one Avro schema.
    abstract class ColumnEncoder
      # Null bitmap, or a null pointer if no row is null.
      @bits : Pointer(UInt8)
      @bit_offset : Int64
      @null_tag = Tag.new
      @value_tag = Tag.new

      # Encoded index of a branch of a union, of one or two bytes, or none.
      # :nodoc:
      struct Tag
        getter bytes : UInt16 = 0_u16
        getter size : Int32 = 0

        def initialize
        end

        def initialize(branch : Int32)
          @size = branch < 64 ? 1 : 2
          @bytes = (branch < 64 ? branch * 2 : branch * 2 & 0x7F | 0x80 | branch >> 6 << 8).to_u16
        end
      end

      def initialize(@column : Arrow::ColumnArray, @name : ::String)
        # The other two would have to compute theirs, and find nulls among their values.
        computed = @column.is_a?(Arrow::UnionArray) || @column.is_a?(Arrow::RunEndEncodedArray)
        validity = computed ? nil : @column.validity
        @bits = validity ? validity.buffer.data_ptr : Pointer(UInt8).null
        @bit_offset = validity ? validity.bit_offset.to_i64 : 0_i64
      end

      protected def tags=(tags : {Tag, Tag}) : Nil
        @null_tag, @value_tag = tags
      end

      @[AlwaysInline]
      protected def null?(row : Int32) : Bool
        return false if @bits.null?
        bit = @bit_offset &+ row
        @bits[bit >> 3] >> (bit & 7) & 1 == 0
      end

      # Appends the value at `row`.
      @[AlwaysInline]
      def write(dst : RawBuffer, row : Int32) : Nil
        if null?(row)
          write_null(dst, row)
        else
          write_tag(dst, @value_tag) if @value_tag.size > 0
          write_value(dst, row)
        end
      end

      protected def write_null(dst : RawBuffer, row : Int32) : Nil
        raise CodecError.new("Null at row #{row} of non-nullable column #{@name.inspect}") if @null_tag.size == 0
        write_tag(dst, @null_tag)
      end

      @[AlwaysInline]
      private def write_tag(dst : RawBuffer, tag : Tag) : Nil
        dst.reserve(2).as(Pointer(UInt16)).value = tag.bytes
        dst.advance(tag.size)
      end

      protected abstract def write_value(dst : RawBuffer, row : Int32) : Nil

      @[AlwaysInline]
      protected def write_long(dst : RawBuffer, value : Int64) : Nil
        rest = (value.to_u64! << 1) ^ (value >> 63).to_u64!
        start = dst.reserve(10)
        p = start
        while rest >= 0x80
          p.value = (rest | 0x80).to_u8!
          p += 1
          rest >>= 7
        end
        p.value = rest.to_u8!
        dst.advance((p + 1 - start).to_i32!)
      end

      # Creates the encoder that writes `column`, named `name` in messages, as `schema`.
      #
      # Raises `CodecError` if `schema` cannot hold the type of the column, and
      # `SchemaError` if it could not without losing precision.
      def self.create(column : Arrow::ColumnArray, schema : Schema, name : ::String) : ColumnEncoder
        value = schema
        tags = {Tag.new, Tag.new}
        if schema.kind.union? && union?(column)
          # Members write the index of their branch themselves.
          tags = {schema.null_branch_index.try { |null| Tag.new(null) } || Tag.new, Tag.new}
        elsif schema.kind.union?
          branches = schema.branches
          if schema.nullable_union?
            null = schema.null_branch_index.not_nil!
            value = branches[1 - null]
            tags = {Tag.new(null), Tag.new(1 - null)}
          elsif branches.size == 1
            value = branches[0]
            tags = {value.kind.null? ? Tag.new(0) : Tag.new, Tag.new(0)}
          else
            mismatch(column, schema, name)
          end
        end
        encoder = create_value(column, value, name)
        encoder.tags = tags
        encoder
      end

      # Returns whether the values of `column` are those of a union.
      private def self.union?(column : Arrow::ColumnArray) : Bool
        case column
        when Arrow::UnionArray         then true
        when Arrow::DictionaryArray    then union?(column.values)
        when Arrow::RunEndEncodedArray then union?(column.values)
        when Arrow::ConstantArray      then union?(column.value)
        else                                false
        end
      end

      private def self.mismatch(column : Arrow::ColumnArray, schema : Schema, name : ::String) : NoReturn
        raise CodecError.new("Column #{name.inspect} of type #{column.data_type} cannot be written as Avro #{schema.logical_type || schema.kind.avro_name}")
      end

      private def self.create_value(column : Arrow::ColumnArray, schema : Schema, name : ::String) : ColumnEncoder
        kind = schema.kind
        encoder = case column
                  when Arrow::NullColumnArray then NullEncoder.new(column, name, kind.null?)
                  when Arrow::ConstantArray   then IndirectEncoder.new(column, name, create_value(column.value, schema, name), nil)
                  when Arrow::DictionaryArray
                    IndirectEncoder.new(column, name, create_value(column.values, schema, name), column.keys)
                  when Arrow::RunEndEncodedArray then RunEncoder.new(column, name, create_value(column.values, schema, name))
                  when Arrow::BooleanArray       then BooleanEncoder.new(column, name) if kind.boolean?
                  when Arrow::Int8Array, Arrow::Int16Array, Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array
                    IntegerEncoder.new(column, name, kind.int?) if kind.int? || kind.long?
                  when Arrow::Int32Array   then create_integer(column, schema, name)
                  when Arrow::Int64Array   then create_integer(column, schema, name)
                  when Arrow::Float16Array then HalfEncoder.new(column, name, kind.double?) if kind.float? || kind.double?
                  when Arrow::Float32Array then FloatEncoder.new(column, name) if kind.float?
                  when Arrow::Float64Array then FloatEncoder.new(column, name) if kind.double?
                  when Arrow::Utf8ViewArray
                    if kind.enum?
                      EnumEncoder.new(column, name, schema)
                    elsif kind.string? || kind.bytes?
                      BytesEncoder.new(column, column, name, -1, kind.string?)
                    end
                  when Arrow::BinaryViewArray
                    BytesEncoder.new(column, column, name, kind.fixed? ? schema.fixed_size : -1, kind.string?) if kind.string? || kind.bytes? || kind.fixed?
                  when Arrow::FixedSizeBinaryArray then create_fixed(column, schema, name)
                  when Arrow::Decimal128Array      then create_decimal(column, schema, name)
                  when Arrow::Int256Array          then create_decimal(column, schema, name)
                  when Arrow::IntervalArray        then DurationEncoder.new(column, name) if kind.fixed? && schema.fixed_size == 12
                  when Arrow::StructArray          then create_struct(column, schema, name) if kind.record?
                  when Arrow::UnionArray           then create_union(column, schema, name) if kind.union?
                  when Arrow::ListArray
                    ListEncoder.new(column, column.offsets_ptr, name, items(column.values, schema, name)) if kind.array?
                  when Arrow::ListViewArray      then RangeEncoder.new(column, column, name, items(column.values, schema, name)) if kind.array?
                  when Arrow::FixedSizeListArray then RangeEncoder.new(column, column, name, items(column.values, schema, name)) if kind.array?
                  when Arrow::MapArray           then create_map(column, schema, name)
                  end
        encoder || mismatch(column, schema, name)
      ensure
        Arrow.keep_alive(column)
      end

      private def self.items(values : Arrow::ColumnArray, schema : Schema, name : ::String) : ::Array(ColumnEncoder)
        [create(values, schema.items.not_nil!, name)]
      end

      # `Int32Array` and `Int64Array` hold numbers, times, and small decimals.
      private def self.create_integer(column : Arrow::Int32Array | Arrow::Int64Array, schema : Schema, name : ::String) : ColumnEncoder?
        type = column.data_type
        return create_decimal(column, schema, name) if type.decimal?
        return unless schema.kind.long? || schema.kind.int?
        logical_type = schema.logical_type
        if type.kind.date64?
          return logical_type == "date" ? DayEncoder.new(column, name) : nil
        end
        family = time_family(type)
        target = ticks_per_second(logical_type)
        return IntegerEncoder.new(column, name, schema.kind.int?) unless family && logical_type && target
        # A time of day, for example, is no point in time.
        return unless logical_type.includes?(family)
        source = ticks_per_second(type)
        if source > target
          raise SchemaError.new("Column #{name.inspect} (#{type}) cannot be written as #{logical_type} without losing precision")
        end
        return IntegerEncoder.new(column, name, schema.kind.int?) if source == target
        ScaledEncoder.new(column, column, name, target // source, logical_type, schema.kind.int?)
      end

      # Returns the part of the names of the logical types for the kind of times of `type`.
      private def self.time_family(type : Arrow::DataType) : ::String?
        case type.kind
        when .timestamp?        then "timestamp-"
        when .duration?         then "duration-"
        when .time32?, .time64? then "time-"
        end
      end

      private def self.ticks_per_second(type : Arrow::DataType) : Int64
        case type.time_unit || Arrow::TimeUnit::Microsecond
        in .second?      then 1_i64
        in .millisecond? then 1_000_i64
        in .microsecond? then 1_000_000_i64
        in .nanosecond?  then 1_000_000_000_i64
        end
      end

      private def self.ticks_per_second(logical_type : ::String?) : Int64?
        case logical_type
        when "timestamp-millis", "local-timestamp-millis", "arrow.duration-millis", "time-millis" then 1_000_i64
        when "timestamp-micros", "local-timestamp-micros", "arrow.duration-micros", "time-micros" then 1_000_000_i64
        when "timestamp-nanos", "local-timestamp-nanos", "arrow.duration-nanos", "arrow.time-nanos"
          1_000_000_000_i64
        when "arrow.duration-seconds" then 1_i64
        end
      end

      private def self.create_decimal(column : A, schema : Schema, name : ::String) : ColumnEncoder? forall A
        return unless schema.kind.bytes? || schema.kind.fixed?
        scale = column.data_type.decimal_scale.to_i32
        if schema.logical_type == "decimal"
          if (schema.scale || 0) != scale
            raise SchemaError.new("Column #{name.inspect} has decimal scale #{scale}, but its Avro type has #{schema.scale || 0}")
          end
          precision = schema.precision
          precision = nil if precision && precision >= column.data_type.decimal_precision
        end
        DecimalEncoder.new(column, column, name, schema.kind.fixed? ? schema.fixed_size : -1, precision)
      end

      private def self.create_fixed(column : Arrow::FixedSizeBinaryArray, schema : Schema, name : ::String) : ColumnEncoder?
        case schema.kind
        when .bytes? then BytesEncoder.new(column, column, name, -1, false)
        when .fixed?
          size = column.byte_width
          unless schema.fixed_size == size
            raise SchemaError.new("Values of column #{name.inspect} have #{size} bytes, but its Avro fixed type has #{schema.fixed_size}")
          end
          BytesEncoder.new(column, column, name, size, false)
        when .string?
          UUIDEncoder.new(column, name) if schema.logical_type == "uuid" && column.byte_width == 16
        end
      end

      # Members are matched with the branches by position, leaving out nulls.
      private def self.create_union(column : Arrow::UnionArray, schema : Schema, name : ::String) : ColumnEncoder
        fields = column.data_type.child_fields.not_nil!
        null = schema.null_branch_index || -1
        branches = (0...schema.branches.size).reject { |branch| schema.branches[branch].kind.null? }
        members = fields.count { |field| !field.data_type.null? }
        unless members == branches.size
          raise SchemaError.new("Column #{name.inspect} has a union of #{members} types besides null, but its Avro union has #{branches.size}")
        end
        encoders = column.children.map_with_index do |child, i|
          branch = fields[i].data_type.null? ? null : branches.shift
          type = branch < 0 ? Schema.null : schema.branches[branch]
          encoder = create_value(child, type, "#{name}.#{fields[i].name}")
          encoder.tags = {null < 0 ? Tag.new : Tag.new(null), branch < 0 ? Tag.new : Tag.new(branch)}
          encoder.as(ColumnEncoder)
        end
        UnionEncoder.new(column, name, encoders)
      end

      private def self.create_struct(column : Arrow::StructArray, schema : Schema, name : ::String) : ColumnEncoder
        unless column.children.size == schema.fields.size
          raise SchemaError.new("Column #{name.inspect} has #{column.children.size} fields, but its Avro record has #{schema.fields.size}")
        end
        # Fields are matched by position, like columns, unless all are found by name.
        order = schema.fields.map { |field| column.field_names.index(ArrowSchemaMapper.arrow_name(field)) }
        by_name = order.none?(&.nil?) && order.uniq.size == order.size
        fields = schema.fields.map_with_index do |field, i|
          child = by_name ? order[i].not_nil! : i
          create(column.children[child], field.schema, "#{name}.#{column.field_names[child]}")
        end
        StructEncoder.new(column, name, fields)
      end

      private def self.create_map(column : Arrow::MapArray, schema : Schema, name : ::String) : ColumnEncoder?
        case schema.kind
        when .map?
          children = [create(column.keys, Schema.string, "#{name}.key"), create(column.values, schema.values.not_nil!, "#{name}.value")]
          ListEncoder.new(column, column.offsets_ptr, name, children)
        when .array?
          items = schema.items.not_nil!
          return unless items.kind.record?
          ListEncoder.new(column, column.offsets_ptr, name, [create_struct(column.entries, items, name)] of ColumnEncoder)
        end
      ensure
        Arrow.keep_alive(column)
      end

      private class NullEncoder < ColumnEncoder
        def initialize(column : Arrow::ColumnArray, name : ::String, @null_type : Bool)
          super(column, name)
        end

        @[AlwaysInline]
        def write(dst : RawBuffer, row : Int32) : Nil
          write_null(dst, row) unless @null_type && @value_tag.size == 0
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
        end
      end

      # Constants and dictionaries. Nulls may be among their values.
      private class IndirectEncoder < ColumnEncoder
        def initialize(column : Arrow::ColumnArray, name : ::String, @values : ColumnEncoder, @keys : Arrow::Int32Array?)
          super(column, name)
        end

        protected def tags=(tags : {Tag, Tag}) : Nil
          super
          @values.tags = tags
        end

        def write(dst : RawBuffer, row : Int32) : Nil
          if null?(row)
            write_null(dst, row)
          else
            @values.write(dst, @keys.try(&.raw_value(row)) || 0)
          end
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          @values.write_value(dst, @keys.try(&.raw_value(row)) || 0)
        end
      end

      # Run-end encoded values, which are looked up once per run.
      private class RunEncoder < ColumnEncoder
        @run = 0
        # Rows of the current run.
        @first = 0
        @last = 0

        def initialize(@runs : Arrow::RunEndEncodedArray, name : ::String, @values : ColumnEncoder)
          super(@runs, name)
        end

        protected def tags=(tags : {Tag, Tag}) : Nil
          super
          @values.tags = tags
        end

        def write(dst : RawBuffer, row : Int32) : Nil
          @values.write(dst, run_of(row))
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          @values.write_value(dst, run_of(row))
        end

        private def run_of(row : Int32) : Int32
          return @run if @first <= row < @last
          @run = @runs.physical_index(row)
          @first = @run == 0 ? 0 : clip(@runs.run_end(@run - 1))
          @last = clip(@runs.run_end(@run))
          @run
        end

        private def clip(run_end : Int64) : Int32
          (run_end - @runs.offset).clamp(0_i64, @runs.length.to_i64).to_i32
        end
      end

      # Members of the union write the index of their branch, nulls included.
      private class UnionEncoder < ColumnEncoder
        def initialize(@values : Arrow::UnionArray, name : ::String, @members : ::Array(ColumnEncoder))
          super(@values, name)
        end

        def write(dst : RawBuffer, row : Int32) : Nil
          write_value(dst, row)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          offsets = @values.offsets_ptr?
          @members[@values.child_index(row)].write(dst, offsets ? offsets[row] : row)
        end
      end

      private class BooleanEncoder < ColumnEncoder
        def initialize(@values : Arrow::BooleanArray, name : ::String)
          super(@values, name)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          dst.write_byte(@values.raw_value(row) ? 1_u8 : 0_u8)
        end
      end

      private class IntegerEncoder(T) < ColumnEncoder
        @values : Pointer(T)

        # `int` is whether the Avro type is `int` instead of `long`.
        def initialize(column : Arrow::PrimitiveArray(T), name : ::String, @int : Bool)
          super(column, name)
          @values = column.values_ptr
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          value = @values[row]
          if @int && !(Int32::MIN <= value <= Int32::MAX)
            raise CodecError.new("Value #{value} of column #{@name.inspect} does not fit in an Avro int")
          elsif value.is_a?(UInt64) && value > Int64::MAX
            raise CodecError.new("Value #{value} of column #{@name.inspect} does not fit in an Avro long")
          end
          write_long(dst, value.to_i64!)
        end
      end

      # Times in a finer unit.
      private class ScaledEncoder(A) < ColumnEncoder
        # `int` is whether the Avro type is `int` instead of `long`.
        def initialize(@values : A, column : Arrow::ColumnArray, name : ::String, @factor : Int64, @type : ::String, @int : Bool)
          super(column, name)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          value = @values.raw_value(row).to_i64
          scaled = value &* @factor
          if scaled.tdiv(@factor) != value || (@int && !(Int32::MIN <= scaled <= Int32::MAX))
            raise CodecError.new("Value #{value} of column #{@name.inspect} does not fit in Avro #{@type}")
          end
          write_long(dst, scaled)
        end
      end

      # Dates in milliseconds.
      private class DayEncoder(A) < ColumnEncoder
        MILLIS_PER_DAY = 86_400_000_i64

        def initialize(@values : A, name : ::String)
          super(@values, name)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          value = @values.raw_value(row).to_i64
          day, rest = value.divmod(MILLIS_PER_DAY)
          unless rest == 0 && Int32::MIN <= day <= Int32::MAX
            raise CodecError.new("Value #{value} of column #{@name.inspect} is not a whole day, as an Avro date must be, or out of range")
          end
          write_long(dst, day)
        end
      end

      # Numbers of 16 bits, for which Avro has no type.
      private class HalfEncoder < ColumnEncoder
        def initialize(@values : Arrow::Float16Array, name : ::String, @double : Bool)
          super(@values, name)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          value = @values.raw_value(row).to_f32
          size = @double ? 8 : 4
          target = Bytes.new(dst.reserve(size), size)
          if @double
            IO::ByteFormat::LittleEndian.encode(value.to_f64, target)
          else
            IO::ByteFormat::LittleEndian.encode(value, target)
          end
          dst.advance(size)
        end
      end

      private class FloatEncoder(T) < ColumnEncoder
        @values : Pointer(T)

        def initialize(column : Arrow::PrimitiveArray(T), name : ::String)
          super(column, name)
          @values = column.values_ptr
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          value = @values[row]
          IO::ByteFormat::LittleEndian.encode(value, Bytes.new(dst.reserve(sizeof(typeof(value))), sizeof(typeof(value))))
          dst.advance(sizeof(typeof(value)))
        end
      end

      private class BytesEncoder(A) < ColumnEncoder
        # `fixed_size` is negative unless the Avro type is `fixed`.
        def initialize(@values : A, column : Arrow::ColumnArray, name : ::String, @fixed_size : Int32, @text : Bool)
          super(column, name)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          bytes = @values.raw_bytes(row)
          if @fixed_size < 0
            write_long(dst, bytes.size.to_i64)
          elsif bytes.size != @fixed_size
            raise CodecError.new("Value of column #{@name.inspect} has #{bytes.size} bytes, but its Avro fixed type has #{@fixed_size}")
          end
          if @text && !UTF8.valid?(bytes.to_unsafe, bytes.size)
            raise CodecError.new("Value at row #{row} of column #{@name.inspect} is not valid UTF-8")
          end
          dst.write(bytes)
        end
      end

      # UUIDs in text form.
      private class UUIDEncoder < ColumnEncoder
        def initialize(@values : Arrow::FixedSizeBinaryArray, name : ::String)
          super(@values, name)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          write_long(dst, UUIDText::SIZE.to_i64)
          UUIDText.write(@values.raw_bytes(row).to_unsafe, dst.reserve(UUIDText::SIZE))
          dst.advance(UUIDText::SIZE)
        end
      end

      private class EnumEncoder < ColumnEncoder
        @symbols : Hash(Bytes, Int32)

        def initialize(@values : Arrow::Utf8ViewArray, name : ::String, schema : Schema)
          super(@values, name)
          @symbols = schema.symbols.each_with_index.to_h { |symbol, i| {symbol.to_slice, i} }
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          bytes = @values.raw_bytes(row)
          index = @symbols[bytes]? || raise CodecError.new("Value #{::String.new(bytes).inspect} of column #{@name.inspect} is not a symbol of its Avro enum")
          write_long(dst, index.to_i64)
        end
      end

      private class DecimalEncoder(A) < ColumnEncoder
        # Values must have fewer digits than this, if it is not nil.
        @limit : Arrow::Int256?

        # `fixed_size` is negative unless the Avro type is `fixed`. `precision` is that of
        # the Avro type if it is less than that of the column.
        def initialize(@values : A, column : Arrow::ColumnArray, name : ::String, @fixed_size : Int32, @precision : Int32?)
          super(column, name)
          @limit = @precision.try { |digits| Arrow::Int256.pow10(digits) }
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          value = unscaled(@values, row)
          check_precision(value)
          size = @fixed_size
          if size < 0
            size = LogicalTypes.decimal_size(value)
            write_long(dst, size.to_i64)
          end
          LogicalTypes.write_decimal(value, dst.reserve(size), size)
          dst.advance(size)
        end

        @[AlwaysInline]
        private def unscaled(values : Arrow::Decimal128Array, row : Int32) : Int128
          values.values_ptr[row]
        end

        @[AlwaysInline]
        private def unscaled(values : Arrow::Int256Array, row : Int32) : Arrow::Int256
          values.raw_value(row)
        end

        @[AlwaysInline]
        private def unscaled(values : Arrow::Int32Array | Arrow::Int64Array, row : Int32) : Int128
          values.raw_value(row).to_i128
        end

        @[AlwaysInline]
        private def check_precision(value : Int128 | Arrow::Int256) : Nil
          limit = @limit || return
          wide = value.is_a?(Arrow::Int256) ? value : Arrow::Int256.new(value)
          return if -limit < wide < limit
          raise CodecError.new("Decimal value #{value} of column #{@name.inspect} has more than the #{@precision} digits of its Avro type")
        end
      end

      private class DurationEncoder < ColumnEncoder
        def initialize(@values : Arrow::IntervalArray, name : ::String)
          super(@values, name)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          months, days, millis = parts(row)
          unless {months, days, millis}.all? { |part| 0 <= part <= UInt32::MAX }
            raise CodecError.new("Interval at row #{row} of column #{@name.inspect} is negative or too large for an Avro duration")
          end
          p = dst.reserve(12)
          {months, days, millis}.each_with_index do |part, i|
            IO::ByteFormat::LittleEndian.encode(part.to_u32, Bytes.new(p + i * 4, 4))
          end
          dst.advance(12)
        end

        private def parts(row : Int32) : {Int64, Int64, Int64}
          case @values.unit
          in .year_month? then {@values.raw_year_month(row).to_i64, 0_i64, 0_i64}
          in .day_time?
            value = @values.raw_day_time(row)
            {0_i64, value.days.to_i64, value.milliseconds.to_i64}
          in .month_day_nano?
            value = @values.raw_month_day_nano(row)
            unless value.nanoseconds.divisible_by?(1_000_000)
              raise CodecError.new("Interval at row #{row} of column #{@name.inspect} is not a whole number of milliseconds, as an Avro duration must be")
            end
            {value.months.to_i64, value.days.to_i64, value.nanoseconds // 1_000_000}
          end
        end
      end

      private class StructEncoder < ColumnEncoder
        def initialize(column : Arrow::StructArray, name : ::String, @fields : ::Array(ColumnEncoder))
          super(column, name)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          @fields.each(&.write(dst, row))
        end
      end

      # Lists, and maps, whose items consist of a key and a value.
      private class ListEncoder < ColumnEncoder
        def initialize(column : Arrow::ColumnArray, @offsets : Pointer(Int32), name : ::String, @children : ::Array(ColumnEncoder))
          super(column, name)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          write_items(dst, @offsets[row], @offsets[row + 1])
        end

        protected def write_items(dst : RawBuffer, first : Int32, last : Int32) : Nil
          if last > first
            write_long(dst, (last - first).to_i64)
            (first...last).each { |item| @children.each(&.write(dst, item)) }
          end
          dst.write_byte(0_u8)
        end
      end

      # Lists that are not one after another.
      private class RangeEncoder(A) < ListEncoder
        def initialize(@lists : A, column : Arrow::ColumnArray, name : ::String, children : ::Array(ColumnEncoder))
          super(column, Pointer(Int32).null, name, children)
        end

        protected def write_value(dst : RawBuffer, row : Int32) : Nil
          write_items(dst, *@lists.value_range(row))
        end
      end
    end
  end
end
