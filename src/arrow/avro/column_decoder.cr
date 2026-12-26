require "./column_builder"
require "./uuid_text"
require "./value_text"

module Arrow
  module Avro
    # :nodoc:
    # Reads the rows of a block into column builders.
    class ColumnDecoder
      # The lists, unions, enums and text of a batch may expand to this many bytes of buffers
      # whatever the size of its blocks.
      LIST_BYTES = 1_i64 << 30
      # Beyond that, they may expand by this factor.
      MAX_EXPANSION = 64
      # List items without bytes that one batch may hold.
      MAX_EMPTY_VALUES = BinaryDecoder::MAX_ZERO_WIDTH_ITEMS * 16

      # Number of them that may still follow.
      @empty_values : Int64 = MAX_EMPTY_VALUES
      # Bytes the batch was decoded from, and of buffers for list items, union members,
      # symbols and text.
      @input_bytes = 0_i64
      @expanded_bytes = 0_i64

      # What to do with one column, with a copy of what is needed for every value.
      private struct Step
        getter plan : ColumnPlan
        getter kind : ColumnPlan::Kind
        getter branches : Int32
        getter null_branch : Int32
        getter builder : ColumnBuilder?

        def initialize(@plan : ColumnPlan, @builder : ColumnBuilder?)
          @kind = @plan.kind
          @branches = @plan.branches
          @null_branch = @plan.null_branch
        end
      end

      # `outputs` holds for each plan the index of its builder, or -1 to skip it.
      def initialize(@plans : ::Array(ColumnPlan), @outputs : ::Array(Int32))
      end

      def start_batch : Nil
        @empty_values = MAX_EMPTY_VALUES
        @input_bytes = 0_i64
        @expanded_bytes = 0_i64
      end

      # Decodes `rows` from `p` and returns the end of the last one.
      def decode(p : Pointer(UInt8), p_end : Pointer(UInt8), builders : ::Array(ColumnBuilder), rows : Range(Int32, Int32)) : Pointer(UInt8)
        @input_bytes += p_end - p
        steps = @plans.map_with_index do |plan, i|
          output = @outputs[i]
          Step.new(plan, output < 0 ? nil : builders[output])
        end
        row = rows.begin
        while row < rows.end
          steps.each do |step|
            if builder = step.builder
              p = decode_value(p, p_end, step, builder, row)
            else
              p = skip_value(p, p_end, step.plan)
            end
          end
          row += 1
        end
        p
      end

      @[AlwaysInline]
      private def read_varint(p : Pointer(UInt8), p_end : Pointer(UInt8)) : {UInt64, Pointer(UInt8)}
        raise CodecError.new("Unexpected EOF reading Avro varint") if p >= p_end
        byte = p.value
        return {byte.to_u64, p + 1} if byte < 0x80
        result = (byte & 0x7F).to_u64
        shift = 7
        p += 1
        while true
          raise CodecError.new("Unexpected EOF reading Avro varint") if p >= p_end
          byte = p.value
          p += 1
          result |= (byte & 0x7F).to_u64 << shift
          if byte < 0x80
            raise CodecError.new("Avro varint overflow") if shift == 63 && byte > 1
            return {result, p}
          end
          shift += 7
          raise CodecError.new("Avro varint overflow") if shift > 63
        end
      end

      @[AlwaysInline]
      private def read_long(p : Pointer(UInt8), p_end : Pointer(UInt8)) : {Int64, Pointer(UInt8)}
        u, p = read_varint(p, p_end)
        {(u >> 1).to_i64! ^ -((u & 1).to_i64!), p}
      end

      @[AlwaysInline]
      private def read_int(p : Pointer(UInt8), p_end : Pointer(UInt8)) : {Int32, Pointer(UInt8)}
        return {(p.value >> 1).to_i32 ^ -((p.value & 1).to_i32), p + 1} if p < p_end && p.value < 0x80
        u, next_p = read_varint(p, p_end)
        raise CodecError.new("Avro int out of 32-bit range") if u > UInt32::MAX || next_p - p > 5
        {(u >> 1).to_i32! ^ -((u & 1).to_i32!), next_p}
      end

      # Reads the size of a value of variable size that lies within the block.
      @[AlwaysInline]
      private def read_size(p : Pointer(UInt8), p_end : Pointer(UInt8)) : {Int32, Pointer(UInt8)}
        size, p = read_long(p, p_end)
        raise CodecError.new("Invalid Avro length #{size} with #{p_end - p} bytes left") unless 0 <= size <= p_end - p
        {size.to_i32, p}
      end

      @[AlwaysInline]
      private def check_left(p : Pointer(UInt8), p_end : Pointer(UInt8), size : Int32) : Nil
        raise CodecError.new("Unexpected EOF reading Avro value of #{size} bytes") if size > p_end - p
      end

      @[AlwaysInline]
      private def load(p : Pointer(UInt8), type : T.class) : T forall T
        {% if flag?(:big_endian) %}
          IO::ByteFormat::LittleEndian.decode(T, Bytes.new(p, sizeof(T)))
        {% else %}
          p.as(Pointer(T)).value
        {% end %}
      end

      # Bytes that are read for a string that fits in its view, whatever its size.
      private SHORT_STRING_BYTES = 12

      # Masks of the first bytes of a word: of none for the indices up to 8, and of all
      # eight for those from 16.
      private SHORT_STRING_MASKS = Slice(UInt64).literal(
        0, 0, 0, 0, 0, 0, 0, 0,
        0, 0xff, 0xffff, 0xffffff, 0xffffffff, 0xffffffffff, 0xffffffffffff, 0xffffffffffffff,
        0xffffffffffffffff_u64, 0xffffffffffffffff_u64, 0xffffffffffffffff_u64, 0xffffffffffffffff_u64, 0xffffffffffffffff_u64,
      )

      # Returns the `size` bytes at `p`, at most 12, followed by zeros.
      @[AlwaysInline]
      private def load_short(p : Pointer(UInt8), size : Int32) : {UInt64, UInt64}
        masks = SHORT_STRING_MASKS.to_unsafe
        {load(p, UInt64) & masks[size + 8], load(p + 8, UInt32).to_u64 & masks[size]}
      end

      private def invalid_utf8 : NoReturn
        raise CodecError.new("Invalid UTF-8 in Avro string")
      end

      # Reads the branch of the union around a value and returns whether it is null.
      @[AlwaysInline]
      private def read_null?(p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan | Step) : {Bool, Pointer(UInt8)}
        # Branches 0 and 1 are encoded as 0 and 2.
        if p < p_end && p.value & 0xFD == 0 && plan.branches == 2
          return {(p.value >> 1).to_i32 == plan.null_branch, p + 1}
        end
        branch, p = read_long(p, p_end)
        raise CodecError.new("Union branch index #{branch} out of bounds") unless 0 <= branch < plan.branches
        {branch == plan.null_branch, p}
      end

      @[AlwaysInline]
      private def decode_value(p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan | Step, builder : ColumnBuilder, row : Int32) : Pointer(UInt8)
        if plan.branches > 0
          null, p = read_null?(p, p_end, plan)
          if null
            builder.set_null(row)
            return p
          end
        end

        case plan.kind
        when .int64?
          int64, p = read_long(p, p_end)
          builder.set(row, int64)
          p
        when .int32?
          int32, p = read_int(p, p_end)
          builder.set(row, int32)
          p
        when .float64?
          check_left(p, p_end, 8)
          builder.set(row, load(p, Float64))
          p + 8
        when .string?
          if p_end - p > SHORT_STRING_BYTES && p.value & 1 == 0 && p.value <= 2 * Arrow::StringView::INLINE_MAX_LEN
            size = (p.value >> 1).to_i32
            p += 1
            low, high = load_short(p, size)
            invalid_utf8 unless (low | high) & UTF8::HIGH_BITS == 0 || UTF8.valid?(p, size)
            builder.set_short(row, size, low, high)
          else
            size, p = read_size(p, p_end)
            invalid_utf8 unless UTF8.valid?(p, size)
            builder.set_bytes(row, p, size)
          end
          p + size
        when .float32?
          check_left(p, p_end, 4)
          builder.set(row, load(p, Float32))
          p + 4
        when .boolean?
          check_left(p, p_end, 1)
          raise CodecError.new("Invalid Avro boolean 0x#{p.value.to_s(16)}") if p.value > 1
          builder.set_bool(row, p.value == 1)
          p + 1
        when .bytes?
          size, p = read_size(p, p_end)
          builder.set_bytes(row, p, size)
          p + size
        else
          decode_other(p, p_end, plan.is_a?(Step) ? plan.plan : plan, builder, row)
        end
      end

      private def decode_other(p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan, builder : ColumnBuilder, row : Int32) : Pointer(UInt8)
        case plan.kind
        when .fixed?
          size = plan.fixed_size
          check_left(p, p_end, size)
          builder.set_fixed(row, p, size)
          p + size
        when .fixed_view?
          size = plan.fixed_size
          check_left(p, p_end, size)
          builder.set_bytes(row, p, size)
          p + size
        when .uuid_text?
          size, p = read_size(p, p_end)
          UUIDText.parse(p, size, builder.slot(row))
          p + size
        when .enum_index?
          index, p = read_int(p, p_end)
          raise CodecError.new("Enum index #{index} out of bounds") unless 0 <= index < plan.schema.symbols.size
          builder.set(row, index)
          p
        when .enum?
          index, p = read_int(p, p_end)
          symbol = plan.schema.symbols[index]? if index >= 0
          raise CodecError.new("Enum index #{index} out of bounds") unless symbol
          copied = builder.set_symbol(row, index, symbol)
          expand(copied.to_i64) if copied > 0
          p
        when .decimal_bytes?
          size, p = read_size(p, p_end)
          builder.set(row, LogicalTypes.decode_decimal(p, size))
          p + size
        when .decimal_fixed?
          size = plan.fixed_size
          check_left(p, p_end, size)
          builder.set(row, LogicalTypes.decode_decimal(p, size))
          p + size
        when .decimal256_bytes?
          size, p = read_size(p, p_end)
          builder.set(row, LogicalTypes.decode_decimal256(p, size))
          p + size
        when .decimal256_fixed?
          size = plan.fixed_size
          check_left(p, p_end, size)
          builder.set(row, LogicalTypes.decode_decimal256(p, size))
          p + size
        when .union?
          decode_member(p, p_end, plan, builder, row)
        when .duration?
          check_left(p, p_end, 12)
          builder.set(row, decode_duration(p))
          p + 12
        when .struct?
          plan.children.each_with_index do |child, i|
            p = decode_value(p, p_end, child, builder.children.to_unsafe[i], row)
          end
          p
        when .list?, .map?
          p = decode_items(p, p_end, plan, builder)
          builder.finish_items(row)
          p
        when .text?
          decode_text(p, p_end, plan, builder, row)
        else
          builder.set_null(row)
          p
        end
      end

      private def decode_member(p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan, builder : ColumnBuilder, row : Int32) : Pointer(UInt8)
        branch, p = read_branch(p, p_end, plan)
        growth = builder.children.to_unsafe[branch].member_growth
        expand(growth) if growth > 0
        member, member_row = builder.add_member(row, branch)
        decode_value(p, p_end, plan.children.to_unsafe[branch], member, member_row)
      end

      @[AlwaysInline]
      private def read_branch(p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan) : {Int32, Pointer(UInt8)}
        branch, p = read_long(p, p_end)
        raise CodecError.new("Union branch index #{branch} out of bounds") unless 0 <= branch < plan.children.size
        {branch.to_i32, p}
      end

      # Counts `bytes` of buffers, before they are allocated, and raises if they are too
      # many for the input.
      @[AlwaysInline]
      private def expand(bytes : Int64) : Nil
        @expanded_bytes += bytes
        return if @expanded_bytes <= LIST_BYTES || @expanded_bytes // MAX_EXPANSION <= @input_bytes
        raise CodecError.new("Avro values of #{@input_bytes} bytes expand to #{@expanded_bytes} bytes")
      end

      # Returns how many bytes of text a value may still expand to.
      private def text_limit : Int64
        most = Math.max(LIST_BYTES, @input_bytes * MAX_EXPANSION) - @expanded_bytes
        Math.min(most, Int32::MAX.to_i64 - 1)
      end

      private def decode_items(p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan, builder : ColumnBuilder) : Pointer(UInt8)
        while true
          count, _, p = read_block_header(p, p_end)
          return p if count == 0
          check_items(count, p, p_end, plan, builder)
          row = builder.add_items(count.to_i32)
          last = row + count.to_i32
          while row < last
            i = 0
            while i < plan.children.size
              p = decode_value(p, p_end, plan.children.to_unsafe[i], builder.children.to_unsafe[i], row)
              i += 1
            end
            row += 1
          end
        end
      end

      # Returns the number of items of a block of an array or map, and its size in
      # bytes if known.
      @[AlwaysInline]
      private def read_block_header(p : Pointer(UInt8), p_end : Pointer(UInt8)) : {Int64, Int32?, Pointer(UInt8)}
        count, p = read_long(p, p_end)
        return {count, nil, p} if count >= 0
        raise CodecError.new("Invalid Avro block count: #{count}") if count == Int64::MIN
        size, p = read_size(p, p_end)
        {-count, size, p}
      end

      # Raises unless `count` items may follow, before memory for them is allocated.
      private def check_items(count : Int64, p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan, builder : ColumnBuilder) : Nil
        width = plan.items_min_width
        if width == 0
          if count > BinaryDecoder::MAX_ZERO_WIDTH_ITEMS || count > @empty_values
            raise CodecError.new("Avro block of #{count} empty values exceeds #{BinaryDecoder::MAX_ZERO_WIDTH_ITEMS}")
          end
          @empty_values -= count
        elsif count > (p_end - p) // width
          raise CodecError.new("Avro block of #{count} items exceeds the #{p_end - p} bytes left")
        end
        total = count + builder.items
        raise CodecError.new("Avro batch has more than #{Int32::MAX} list items") if total > Int32::MAX
        expand(count * plan.items_slot_width)
      end

      private def decode_text(p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan, builder : ColumnBuilder, row : Int32) : Pointer(UInt8)
        io = IO::Memory.new(Bytes.new(p, (p_end - p).to_i32, read_only: true), writable: false)
        value = BinaryDecoder.read_value(io, plan.schema, 0, pointerof(@empty_values))
        if value.nil?
          builder.set_null(row)
        else
          text = ValueText.render(value, text_limit)
          expand(text.bytesize.to_i64)
          builder.set_bytes(row, text.to_unsafe, text.bytesize)
        end
        p + io.pos
      end

      # A duration is three unsigned numbers: months, days, and milliseconds.
      private def decode_duration(p : Pointer(UInt8)) : Arrow::IntervalMonthDayNano
        parts = StaticArray(UInt32, 3).new { |i| IO::ByteFormat::LittleEndian.decode(UInt32, Bytes.new(p + i * 4, 4)) }
        if parts[0] > Int32::MAX || parts[1] > Int32::MAX
          raise CodecError.new("Avro duration of #{parts[0]} months and #{parts[1]} days is out of range")
        end
        Arrow::IntervalMonthDayNano.new(parts[0].to_i32, parts[1].to_i32, parts[2].to_i64 * 1_000_000)
      end

      @[AlwaysInline]
      private def skip_value(p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan) : Pointer(UInt8)
        if plan.branches > 0
          null, p = read_null?(p, p_end, plan)
          return p if null
        end

        case plan.kind
        when .int64?
          _, p = read_varint(p, p_end)
          p
        when .int32?
          _, p = read_int(p, p_end)
          p
        when .enum?, .enum_index?
          index, p = read_int(p, p_end)
          raise CodecError.new("Enum index #{index} out of bounds") unless 0 <= index < plan.schema.symbols.size
          p
        when .string?, .bytes?, .decimal_bytes?, .decimal256_bytes?, .uuid_text?
          size, p = read_size(p, p_end)
          p + size
        when .boolean?, .float32?, .float64?, .fixed?, .fixed_view?, .decimal_fixed?, .decimal256_fixed?, .duration?
          size = plan.kind.boolean? ? 1 : plan.kind.float32? ? 4 : plan.kind.float64? ? 8 : plan.fixed_size
          check_left(p, p_end, size)
          p + size
        when .null?
          p
        else
          skip_nested(p, p_end, plan)
        end
      end

      private def skip_nested(p : Pointer(UInt8), p_end : Pointer(UInt8), plan : ColumnPlan) : Pointer(UInt8)
        case plan.kind
        when .struct?
          plan.children.each { |child| p = skip_value(p, p_end, child) }
          p
        when .union?
          branch, p = read_branch(p, p_end, plan)
          skip_value(p, p_end, plan.children.to_unsafe[branch])
        when .list?, .map?
          width = plan.items_min_width
          while true
            count, size, p = read_block_header(p, p_end)
            return p if count == 0
            if size
              p += size
            elsif width > 0
              raise CodecError.new("Avro block of #{count} items exceeds the #{p_end - p} bytes left") if count > (p_end - p) // width
              count.times { plan.children.each { |child| p = skip_value(p, p_end, child) } }
            end
          end
        else
          io = IO::Memory.new(Bytes.new(p, (p_end - p).to_i32, read_only: true), writable: false)
          BinaryDecoder.skip(io, plan.schema)
          p + io.pos
        end
      end
    end
  end
end
