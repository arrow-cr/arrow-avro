require "arrow-array"
require "./column_plan"

module Arrow
  module Avro
    # :nodoc:
    # Writes the values of one column straight into its buffers.
    #
    # Rows are written in order, each once, after `#ensure_capacity` made room.
    class ColumnBuilder
      DATA_BLOCK_SIZE = 64 * 1024
      # Memory for the first items of a list, unless a single one takes more.
      FIRST_ITEMS_BYTES = 16 * 1024

      # Builders of the fields of a struct, the items of a list, or the keys and
      # values of a map.
      getter children : ::Array(ColumnBuilder)
      # Number of rows written to `#children` of a list or map.
      getter items : Int32 = 0
      # Number of rows written to this member of a union.
      getter member_rows : Int32 = 0

      @data_type : Arrow::DataType
      @capacity : Int32
      @null_count = 0
      @validity : Arrow::AlignedBuffer? = nil
      # Rows are valid unless cleared, as most are.
      @validity_ptr : Pointer(UInt8) = Pointer(UInt8).null
      # Values, views, or the offsets of a list or map.
      @buffer : Arrow::AlignedBuffer? = nil
      @ptr : Pointer(UInt8) = Pointer(UInt8).null
      # Bytes per row in `@buffer`, or 0 where a row is a bit.
      @width = 0
      @views = false
      @offsets = false
      # Type ids of a union, whose offsets into its members are in `@buffer`.
      @type_ids : Arrow::AlignedBuffer? = nil
      @type_ids_ptr : Pointer(UInt8) = Pointer(UInt8).null
      # Whether null rows need more than their validity.
      @fills_nulls : Bool
      # Whether rows may be left unwritten because they, or the structs around them, are null.
      @sparse : Bool

      # Whether values have no bytes.
      @empty = false
      # Views of the long symbols of an enum that were written, by index.
      @symbols : Hash(Int32, Arrow::StringView)? = nil

      @blocks = [] of Arrow::AlignedBuffer
      @block : Arrow::AlignedBuffer? = nil
      @block_ptr : Pointer(UInt8) = Pointer(UInt8).null
      @block_used = 0
      @block_size = 0

      def initialize(@plan : ColumnPlan, capacity : Int32, @pool : Arrow::MemoryPool, sparse : Bool = false)
        @data_type = @plan.data_type
        @capacity = Math.max(capacity, 1)
        @sparse = sparse || @plan.nullable?
        @children = ::Array(ColumnBuilder).new(@plan.children.size)
        @fills_nulls = !@plan.children.empty?
        begin
          if @plan.nullable? && !@plan.kind.null? && !@plan.kind.union?
            validity = allocate_validity
            @validity = validity
            @validity_ptr = validity.data_ptr
          end
          allocate_values
          within = @plan.kind.struct? || @plan.kind.union?
          @plan.children.each do |child|
            item_capacity = @plan.kind.struct? ? @capacity : (FIRST_ITEMS_BYTES // Math.max(child.reserved_width, 1_i64)).clamp(1, 16).to_i32
            @children << ColumnBuilder.new(child, item_capacity, @pool, within && @sparse)
          end
        rescue ex
          release
          raise ex
        end
      end

      private def allocate_values : Nil
        case @plan.kind
        in .null?, .struct?                             then return
        in .boolean?                                    then @width = 0
        in .int32?, .float32?, .enum_index?             then @width = 4
        in .int64?, .float64?                           then @width = 8
        in .decimal_bytes?, .decimal_fixed?, .duration? then @width = 16
        in .decimal256_bytes?, .decimal256_fixed?       then @width = 32
        in .uuid_text?                                  then @width = 16
        in .fixed?
          @width = @plan.fixed_size
          return allocate_empty if @width == 0
        in .union?
          @width = 4
          type_ids = Arrow::AlignedBuffer.allocate(@capacity.to_i64, pool: @pool, zero: false)
          @type_ids = type_ids
          @type_ids_ptr = type_ids.data_ptr
        in .string?, .bytes?, .fixed_view?, .enum?, .text?
          @width = 16
          @views = true
          @fills_nulls = true
        in .list?, .map?
          @width = 4
          @offsets = true
        end
        buffer = @width == 0 ? allocate_bits : allocate_rows(@capacity)
        @buffer = buffer
        @ptr = buffer.data_ptr
        @ptr.as(Pointer(Int32)).value = 0 if @offsets
      end

      # Values without bytes need a buffer, but no space in it.
      private def allocate_empty : Nil
        @buffer = Arrow::AlignedBuffer.allocate(0_i64, pool: @pool)
        @empty = true
      end

      private def allocate_bits : Arrow::AlignedBuffer
        Arrow::AlignedBuffer.allocate(Arrow::ValidityBitmap.words_for_bits(@capacity).to_i64 * 8, pool: @pool, zero: true)
      end

      private def allocate_validity : Arrow::AlignedBuffer
        size = Arrow::ValidityBitmap.words_for_bits(@capacity).to_i64 * 8
        validity = Arrow::AlignedBuffer.allocate(size, pool: @pool, zero: false)
        validity.data_ptr.to_slice(size).fill(0xFF_u8)
        validity
      end

      private def allocate_rows(capacity : Int32) : Arrow::AlignedBuffer
        rows = @offsets ? capacity.to_i64 + 1 : capacity.to_i64
        Arrow::AlignedBuffer.allocate(rows * @width, pool: @pool, zero: @sparse && !@offsets)
      end

      # Makes room for `needed` rows, of which `rows` have been written.
      @[AlwaysInline]
      def ensure_capacity(needed : Int32, rows : Int32) : Nil
        grow(needed, rows) if needed > @capacity
      end

      private def grow(needed : Int32, rows : Int32) : Nil
        @capacity = Math.max(Math.min(@capacity.to_i64 * 2, Int32::MAX.to_i64).to_i32, needed)
        if validity = @validity
          grown = copy_to(allocate_validity, validity, Arrow::ValidityBitmap.bytes_for_bits(rows).to_i64)
          @validity = grown
          @validity_ptr = grown.data_ptr
        end
        if type_ids = @type_ids
          grown = copy_to(Arrow::AlignedBuffer.allocate(@capacity.to_i64, pool: @pool, zero: false), type_ids, rows.to_i64)
          @type_ids = grown
          @type_ids_ptr = grown.data_ptr
        end
        if (buffer = @buffer) && !@empty
          grown = if @width == 0
                    copy_to(allocate_bits, buffer, Arrow::ValidityBitmap.bytes_for_bits(rows).to_i64)
                  else
                    copy_to(allocate_rows(@capacity), buffer, (rows.to_i64 + (@offsets ? 1 : 0)) * @width)
                  end
          @buffer = grown
          @ptr = grown.data_ptr
        end
        @children.each(&.ensure_capacity(needed, rows)) if @plan.kind.struct?
      end

      private def copy_to(target : Arrow::AlignedBuffer, source : Arrow::AlignedBuffer, bytes : Int64) : Arrow::AlignedBuffer
        target.data_ptr.copy_from(source.data_ptr, bytes)
        source.release
        target
      end

      @[AlwaysInline]
      def set_null(row : Int32) : Nil
        clear_valid(row)
        skip(row) if @fills_nulls
      end

      @[AlwaysInline]
      private def clear_valid(row : Int32) : Nil
        @null_count += 1
        @validity_ptr[row >> 3] &= ~(1_u8 << (row & 7)) unless @validity_ptr.null?
      end

      # Fills in what a null row needs: an empty view, an empty list, or null fields.
      protected def skip(row : Int32) : Nil
        if @views
          @ptr.as(Pointer(Arrow::StringView))[row] = Arrow::StringView.new
        elsif @offsets
          finish_items(row)
        elsif @plan.kind.union?
          skip_member(row)
        else
          @children.each(&.skip_within_null(row))
        end
      end

      # Rows of a union always have a member. Those within a null struct get a null
      # if that is a branch, or else share the last value of the first branch, as a value
      # of their own may be large. Without any yet, they get a blank one.
      private def skip_member(row : Int32) : Nil
        null = @plan.children.index(&.kind.null?)
        branch = null || 0
        rows = @children[branch].member_rows
        if null.nil? && rows > 0
          @type_ids_ptr[row] = 0_u8
          @ptr.as(Pointer(Int32))[row] = rows - 1
        else
          member, member_row = add_member(row, branch)
          member.skip_within_null(member_row)
        end
      end

      # Notes that `row` of this union holds a value of member `branch`, and returns the
      # builder and the row to write that value to.
      @[AlwaysInline]
      def add_member(row : Int32, branch : Int32) : {ColumnBuilder, Int32}
        member = @children[branch]
        member_row = member.next_member_row
        @type_ids_ptr[row] = branch.to_u8!
        @ptr.as(Pointer(Int32))[row] = member_row
        {member, member_row}
      end

      # Returns the bytes that the next value of this member of a union adds to its
      # buffers, or 0 if there is room for it.
      @[AlwaysInline]
      def member_growth : Int64
        @member_rows < @capacity ? 0_i64 : @capacity.to_i64 * @plan.slot_width
      end

      protected def next_member_row : Int32
        row = @member_rows
        ensure_capacity(row + 1, row)
        @member_rows = row + 1
        row
      end

      protected def skip_within_null(row : Int32) : Nil
        clear_valid(row)
        skip(row)
      end

      @[AlwaysInline]
      def set_bool(row : Int32, value : Bool) : Nil
        @ptr[row >> 3] |= 1_u8 << (row & 7) if value
      end

      @[AlwaysInline]
      def set(row : Int32, value : T) : Nil forall T
        @ptr.as(Pointer(T))[row] = value
      end

      # Copies the value of a type whose size is that of the plan.
      @[AlwaysInline]
      def set_fixed(row : Int32, source : Pointer(UInt8), size : Int32) : Nil
        (@ptr + row.to_i64 * size).copy_from(source, size)
      end

      # Returns where to write the value of `row`.
      @[AlwaysInline]
      def slot(row : Int32) : Pointer(UInt8)
        @ptr + row.to_i64 * @width
      end

      # Writes a string of at most 12 bytes, which are in `low` and `high`, followed by zeros.
      @[AlwaysInline]
      def set_short(row : Int32, size : Int32, low : UInt64, high : UInt64) : Nil
        words = @ptr.as(Pointer(UInt64)) + row.to_i64 * 2
        words[0] = low << 32 | size.to_u32!
        words[1] = low >> 32 | high << 32
      end

      @[AlwaysInline]
      def set_bytes(row : Int32, source : Pointer(UInt8), size : Int32) : Nil
        views = @ptr.as(Pointer(Arrow::StringView))
        if size <= Arrow::StringView::INLINE_MAX_LEN
          views[row] = Arrow::StringView.make_inline(source, size)
        else
          next_block(size) if size > @block_size - @block_used
          at = @block_used
          copy_text(@block_ptr + at, source, size)
          @block_used = at + size
          views[row] = Arrow::StringView.make_outline(source, size, @blocks.size, at)
        end
      end

      # Writes the symbol of an enum at `index`. Returns the bytes copied, which is none
      # after the first time.
      @[AlwaysInline]
      def set_symbol(row : Int32, index : Int32, symbol : ::String) : Int32
        views = @ptr.as(Pointer(Arrow::StringView))
        size = symbol.bytesize
        if size <= Arrow::StringView::INLINE_MAX_LEN
          views[row] = Arrow::StringView.make_inline(symbol.to_unsafe, size)
          return 0
        end
        symbols = @symbols ||= {} of Int32 => Arrow::StringView
        if view = symbols[index]?
          views[row] = view
          return 0
        end
        set_bytes(row, symbol.to_unsafe, size)
        symbols[index] = views[row]
        size
      end

      # Copies more than 12 bytes. Few are copied faster as two parts that overlap.
      @[AlwaysInline]
      private def copy_text(target : Pointer(UInt8), source : Pointer(UInt8), size : Int32) : Nil
        if size <= 16
          copy_ends(target, source, size, UInt64)
        elsif size <= 32
          copy_ends(target, source, size, UInt128)
        else
          Intrinsics.memcpy(target.as(Void*), source.as(Void*), size.to_u64!, false)
        end
      end

      @[AlwaysInline]
      private def copy_ends(target : Pointer(UInt8), source : Pointer(UInt8), size : Int32, part : T.class) : Nil forall T
        last = size - sizeof(T)
        Intrinsics.memcpy(target.as(Void*), source.as(Void*), sizeof(T).to_u64!, false)
        Intrinsics.memcpy((target + last).as(Void*), (source + last).as(Void*), sizeof(T).to_u64!, false)
      end

      # Makes room for `count` more items of a list or map, and counts them.
      @[AlwaysInline]
      def add_items(count : Int32) : Int32
        first = @items
        @children.each(&.ensure_capacity(first + count, first))
        @items = first + count
        first
      end

      # Ends the list or map at `row` after its last item.
      @[AlwaysInline]
      def finish_items(row : Int32) : Nil
        @ptr.as(Pointer(Int32))[row + 1] = @items
      end

      private def next_block(needed : Int32) : Nil
        close_block
        size = Math.max(DATA_BLOCK_SIZE, needed)
        block = Arrow::AlignedBuffer.allocate(size.to_i64, pool: @pool, zero: false)
        @block = block
        @block_ptr = block.data_ptr
        @block_used = 0
        @block_size = size
      end

      private def close_block : Nil
        block = @block || return
        @block = nil
        @block_size = 0
        if @block_used == 0
          block.release
        else
          @blocks << trim(block, @block_used.to_i64)
        end
        @block_used = 0
      end

      private def trim(buffer : Arrow::AlignedBuffer, bytes : Int64) : Arrow::AlignedBuffer
        return buffer if bytes >= buffer.byte_length
        buffer.slice(0, bytes).tap { buffer.release }
      end

      # Returns the array of the first `rows` rows. The builder is empty afterwards.
      def finish(rows : Int32) : Arrow::ColumnArray
        children = finish_children(rows)
        validity = finish_validity(rows)
        return finish_nested(rows, children, validity) unless @buffer || @plan.kind.null?
        buffer = @buffer
        return Arrow::NullColumnArray.new(rows) unless buffer
        return finish_nested(rows, children, validity) if @offsets
        @buffer = nil
        return Arrow::FixedSizeBinaryArray.new(buffer, rows, validity, @data_type) if @empty
        return Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(buffer, 0, rows), validity, rows) if @width == 0

        values = trim(buffer, rows.to_i64 * @width)
        if @views
          close_block
          blocks = @blocks
          @blocks = [] of Arrow::AlignedBuffer
          return Arrow::BinaryViewArray.new(values, blocks, rows, validity) if @plan.kind.bytes? || @plan.kind.fixed_view?
          return Arrow::Utf8ViewArray.new(values, blocks, rows, validity)
        end
        case @plan.kind
        when .int32?    then Arrow::Int32Array.new(values, rows, validity, @data_type)
        when .int64?    then Arrow::Int64Array.new(values, rows, validity, @data_type)
        when .float32?  then Arrow::Float32Array.new(values, rows, validity, @data_type)
        when .float64?  then Arrow::Float64Array.new(values, rows, validity, @data_type)
        when .duration? then Arrow::IntervalArray.new(values, rows, validity, @data_type)
        when .fixed?, .uuid_text?
          Arrow::FixedSizeBinaryArray.new(values, rows, validity, @data_type)
        when .decimal256_bytes?, .decimal256_fixed?
          Arrow::PrimitiveArray(Arrow::Int256).new(values, rows, validity, @data_type)
        when .enum_index? then finish_dictionary(Arrow::Int32Array.new(values, rows, validity))
        when .union?      then finish_union(values, rows, children)
        else                   Arrow::Decimal128Array.new(values, rows, validity, @data_type)
        end
      end

      private def finish_dictionary(keys : Arrow::Int32Array) : Arrow::ColumnArray
        symbols = Arrow::Utf8ViewArray.from_values(@plan.schema.symbols, pool: @pool)
        Arrow::DictionaryArray.new(keys, symbols, nil, @data_type)
      rescue ex
        keys.release
        symbols.try(&.release)
        raise ex
      end

      private def finish_union(offsets : Arrow::AlignedBuffer, rows : Int32, children : ::Array(Arrow::ColumnArray)) : Arrow::ColumnArray
        type_ids = @type_ids.not_nil!
        @type_ids = nil
        Arrow::UnionArray.new(trim(type_ids, rows.to_i64), children, rows, @data_type, offsets)
      end

      private def finish_children(rows : Int32) : ::Array(Arrow::ColumnArray)
        arrays = ::Array(Arrow::ColumnArray).new(@children.size)
        @children.each do |child|
          arrays << child.finish(@plan.kind.struct? ? rows : @plan.kind.union? ? child.member_rows : @items)
        end
        arrays
      rescue ex
        arrays.try(&.each(&.release))
        raise ex
      end

      private def finish_validity(rows : Int32) : Arrow::ValidityBitmap?
        validity = @validity || return
        @validity = nil
        @validity_ptr = Pointer(UInt8).null
        if @null_count == 0
          validity.release
          return
        end
        clear_rest(validity.to_slice, rows)
        Arrow::ValidityBitmap.new(validity, 0, rows, @null_count)
      end

      # Clears the bits after the first `rows`.
      private def clear_rest(bits : Bytes, rows : Int32) : Nil
        used = Arrow::ValidityBitmap.bytes_for_bits(rows).to_i32
        bits[used, bits.size - used].fill(0_u8)
        bits[used - 1] &= 0xFF_u8 >> (8 - (rows & 7)) if rows & 7 != 0
      end

      private def finish_nested(rows : Int32, children : ::Array(Arrow::ColumnArray), validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        case @plan.kind
        when .struct?
          Arrow::StructArray.new(@data_type.struct_fields.map(&.[0]), children, rows, validity, @data_type)
        when .list?
          Arrow::ListArray.new(finish_offsets(rows), children[0], rows, validity, 0, @data_type)
        else
          entries = Arrow::StructArray.new([@data_type.map_key_name, @data_type.map_value_name], children, @items)
          Arrow::MapArray.new(finish_offsets(rows), entries, rows, validity, 0, @data_type)
        end
      end

      private def finish_offsets(rows : Int32) : Arrow::AlignedBuffer
        buffer = @buffer.not_nil!
        @buffer = nil
        trim(buffer, (rows.to_i64 + 1) * 4)
      end

      def release : Nil
        @validity.try(&.release)
        @validity = nil
        @validity_ptr = Pointer(UInt8).null
        @buffer.try(&.release)
        @buffer = nil
        @type_ids.try(&.release)
        @type_ids = nil
        @block.try(&.release)
        @block = nil
        @blocks.each(&.release)
        @blocks.clear
        @children.each(&.release)
      end
    end
  end
end
