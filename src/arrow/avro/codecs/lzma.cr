require "./raw_buffer"

module Arrow
  module Avro
    # :nodoc:
    # Adaptive probabilities of an LZMA stream, and the state they depend on.
    class LzmaModel
      LITERAL_STATES =       12
      POS_STATES     =       16
      MATCH_MIN      =        2
      MATCH_MAX      =      273
      INITIAL        = 1024_u16

      # Where each group of probabilities starts.
      IS_MATCH    = 0
      IS_REP      = IS_MATCH + LITERAL_STATES * POS_STATES
      IS_REP0     = IS_REP + LITERAL_STATES
      IS_REP1     = IS_REP0 + LITERAL_STATES
      IS_REP2     = IS_REP1 + LITERAL_STATES
      IS_REP0LONG = IS_REP2 + LITERAL_STATES
      SLOTS       = IS_REP0LONG + LITERAL_STATES * POS_STATES
      SPECIAL     = SLOTS + 4 * 64
      ALIGN       = SPECIAL + 128
      MATCH_LEN   = ALIGN + 16
      REP_LEN     = MATCH_LEN + LEN_SIZE
      LITERALS    = REP_LEN + LEN_SIZE

      # Within the probabilities of a length: two choices, then the bit trees.
      LEN_LOW  = 2
      LEN_MID  = LEN_LOW + POS_STATES * 8
      LEN_HIGH = LEN_MID + POS_STATES * 8
      LEN_SIZE = LEN_HIGH + 256

      getter probabilities : Pointer(UInt16)
      getter lc = 3
      getter lp = 0
      getter pb = 2
      property state = 0
      property rep0 = 0_u32
      property rep1 = 0_u32
      property rep2 = 0_u32
      property rep3 = 0_u32

      def initialize
        # `lc + lp` is at most 4.
        @probabilities = Pointer(UInt16).malloc(LITERALS + (0x300 << 4))
      end

      def configure(@lc : Int32, @lp : Int32, @pb : Int32) : Nil
      end

      def reset : Nil
        @probabilities.map!(LITERALS + (0x300 << 4)) { INITIAL }
        @state = 0
        @rep0 = @rep1 = @rep2 = @rep3 = 0_u32
      end

      # Start of the probabilities for a literal after `previous` at `pos`.
      @[AlwaysInline]
      def literal(pos : Int32, previous : UInt8) : Int32
        LITERALS + 0x300 * (((pos & ((1 << @lp) - 1)) << @lc) + (previous >> (8 - @lc)))
      end

      @[AlwaysInline]
      def after_literal : Nil
        @state = @state < 4 ? 0 : @state < 10 ? @state - 3 : @state - 6
      end

      @[AlwaysInline]
      def after_match : Nil
        @state = @state < 7 ? 7 : 10
      end

      @[AlwaysInline]
      def after_rep : Nil
        @state = @state < 7 ? 8 : 11
      end

      @[AlwaysInline]
      def after_short_rep : Nil
        @state = @state < 7 ? 9 : 11
      end
    end

    # :nodoc:
    # Decodes LZMA2 chunks.
    class Lzma2Decoder
      @model = LzmaModel.new
      @probs : Pointer(UInt16)
      @ptr = Pointer(UInt8).null
      @stop = Pointer(UInt8).null
      @range = 0_u32
      @code = 0_u32

      def initialize
        @probs = @model.probabilities
      end

      # Decodes chunks from `pos` in `src` until their end marker, appends the data to
      # `dst`, and returns the position after them.
      def decode(src : Bytes, pos : Int32, dst : RawBuffer, dictionary_size : UInt32) : Int32
        start = dst.size
        needs_dictionary = needs_properties = true
        loop do
          control = byte(src, pos)
          pos += 1
          return pos if control == 0
          if control < 0x80
            corrupt!("chunk type #{control}") if control > 2
            corrupt!("no dictionary reset") if needs_dictionary && control != 1
            if control == 1
              needs_dictionary = false
              start = dst.size
            end
            size = uint16(src, pos) + 1
            pos += 2
            corrupt!("truncated") if size > src.size - pos
            dst.write(src[pos, size])
            pos += size
            next
          end

          reset = (control >> 5) & 3
          corrupt!("no dictionary reset") if needs_dictionary && reset != 3
          if reset == 3
            needs_dictionary = false
            start = dst.size
          end
          unpacked = ((control.to_i32 & 0x1F) << 16) + uint16(src, pos) + 1
          packed = uint16(src, pos + 2) + 1
          pos += 4
          if reset >= 2
            configure(byte(src, pos))
            pos += 1
            needs_properties = false
          end
          corrupt!("no properties") if needs_properties
          @model.reset if reset >= 1
          corrupt!("truncated") if packed > src.size - pos || packed < 5
          @ptr = src.to_unsafe + pos
          @stop = @ptr + packed
          decode_chunk(dst, start, unpacked, dictionary_size)
          pos += packed
        end
      end

      private def configure(properties : UInt8) : Nil
        corrupt!("properties #{properties}") if properties >= 225
        pb, rest = properties.to_i32.divmod(45)
        lp, lc = rest.divmod(9)
        corrupt!("properties #{properties}") if lc + lp > 4
        @model.configure(lc, lp, pb)
      end

      private def byte(src : Bytes, pos : Int32) : UInt8
        src[pos]? || corrupt!("truncated")
      end

      private def uint16(src : Bytes, pos : Int32) : Int32
        byte(src, pos).to_i32 << 8 | byte(src, pos + 1)
      end

      private def decode_chunk(dst : RawBuffer, start : Int32, size : Int32, dictionary_size : UInt32) : Nil
        corrupt!("range coder does not start with 0") unless @ptr.value == 0
        @range = UInt32::MAX
        @code = IO::ByteFormat::BigEndian.decode(UInt32, Bytes.new(@ptr + 1, 4))
        @ptr += 5

        base = dst.reserve(size) - dst.size + start
        pos = dst.size - start
        limit = pos + size
        model = @model
        pos_mask = (1 << model.pb) - 1
        while pos < limit
          corrupt!("truncated") if @ptr > @stop
          pos_state = pos & pos_mask
          state = model.state
          if bit(LzmaModel::IS_MATCH + state * LzmaModel::POS_STATES + pos_state) == 0
            probs = model.literal(pos, pos > 0 ? base[pos - 1] : 0_u8)
            base[pos] = state < 7 ? tree(probs, 8).to_u8! : matched_literal(probs, match_byte(base, pos, model.rep0))
            pos += 1
            model.after_literal
            next
          end

          if bit(LzmaModel::IS_REP + state) == 0
            model.rep3 = model.rep2
            model.rep2 = model.rep1
            model.rep1 = model.rep0
            length = length(LzmaModel::MATCH_LEN, pos_state)
            model.rep0 = distance(length)
            model.after_match
            corrupt!("end marker") if model.rep0 == UInt32::MAX
          else
            if bit(LzmaModel::IS_REP0 + state) == 0
              if bit(LzmaModel::IS_REP0LONG + state * LzmaModel::POS_STATES + pos_state) == 0
                base[pos] = match_byte(base, pos, model.rep0)
                pos += 1
                model.after_short_rep
                next
              end
            else
              if bit(LzmaModel::IS_REP1 + state) == 0
                found = model.rep1
              else
                if bit(LzmaModel::IS_REP2 + state) == 0
                  found = model.rep2
                else
                  found = model.rep3
                  model.rep3 = model.rep2
                end
                model.rep2 = model.rep1
              end
              model.rep1 = model.rep0
              model.rep0 = found
            end
            length = length(LzmaModel::REP_LEN, pos_state)
            model.after_rep
          end

          corrupt!("match of #{length} bytes exceeds the chunk") if length > limit - pos
          match_byte(base, pos, model.rep0)
          corrupt!("distance #{model.rep0} exceeds the dictionary") if model.rep0 >= dictionary_size
          copy(base + pos, model.rep0.to_i32 + 1, length)
          pos += length
        end
        normalize
        corrupt!("chunk size") unless @ptr == @stop && @code == 0
        dst.advance(size)
      end

      # Returns the byte `distance + 1` before `pos`.
      @[AlwaysInline]
      private def match_byte(base : Pointer(UInt8), pos : Int32, distance : UInt32) : UInt8
        corrupt!("distance #{distance} at #{pos}") if distance >= pos
        base[pos - 1 - distance.to_i32!]
      end

      @[AlwaysInline]
      private def copy(dst : Pointer(UInt8), offset : Int32, length : Int32) : Nil
        src = dst - offset
        if offset >= length
          dst.copy_from(src, length)
        else
          i = 0
          while i < length
            dst[i] = src[i]
            i += 1
          end
        end
      end

      @[AlwaysInline]
      private def normalize : Nil
        return if @range >= 1_u32 << 24
        @range <<= 8
        # Reads past the end are detected by the callers.
        @code = (@code << 8) | (@ptr < @stop ? @ptr.value : 0_u8)
        @ptr += 1
      end

      @[AlwaysInline]
      private def bit(index : Int32) : Int32
        normalize
        prob = @probs + index
        bound = (@range >> 11) &* prob.value
        if @code < bound
          @range = bound
          prob.value += (2048_u16 - prob.value) >> 5
          0
        else
          @range -= bound
          @code -= bound
          prob.value -= prob.value >> 5
          1
        end
      end

      @[AlwaysInline]
      private def tree(index : Int32, bits : Int32) : Int32
        symbol = 1
        bits.times { symbol = (symbol << 1) | bit(index + symbol) }
        symbol - (1 << bits)
      end

      @[AlwaysInline]
      private def reverse_tree(index : Int32, bits : Int32) : UInt32
        symbol = 1
        value = 0_u32
        bits.times do |i|
          found = bit(index + symbol)
          symbol = (symbol << 1) | found
          value |= found.to_u32 << i
        end
        value
      end

      private def matched_literal(index : Int32, match : UInt8) : UInt8
        symbol = 1
        expected = match.to_i32
        while symbol < 0x100
          expected <<= 1
          match_bit = expected & 0x100
          found = bit(index + 0x100 + match_bit + symbol)
          symbol = (symbol << 1) | found
          break if (match_bit != 0) != (found == 1)
        end
        while symbol < 0x100
          symbol = (symbol << 1) | bit(index + symbol)
        end
        symbol.to_u8!
      end

      private def length(index : Int32, pos_state : Int32) : Int32
        if bit(index) == 0
          LzmaModel::MATCH_MIN + tree(index + LzmaModel::LEN_LOW + pos_state * 8, 3)
        elsif bit(index + 1) == 0
          LzmaModel::MATCH_MIN + 8 + tree(index + LzmaModel::LEN_MID + pos_state * 8, 3)
        else
          LzmaModel::MATCH_MIN + 16 + tree(index + LzmaModel::LEN_HIGH, 8)
        end
      end

      private def distance(length : Int32) : UInt32
        slot = tree(LzmaModel::SLOTS + Math.min(length - LzmaModel::MATCH_MIN, 3) * 64, 6)
        return slot.to_u32 if slot < 4
        bits = (slot >> 1) - 1
        base = (2_u32 | (slot & 1)) << bits
        return base + reverse_tree(LzmaModel::SPECIAL + base.to_i32 - slot, bits) if slot < 14
        direct = 0_u32
        (bits - 4).times do
          normalize
          @range >>= 1
          if @code >= @range
            @code -= @range
            direct = (direct << 1) | 1
          else
            direct <<= 1
          end
        end
        base &+ (direct << 4) &+ reverse_tree(LzmaModel::ALIGN, 4)
      end

      private def corrupt!(message : ::String) : NoReturn
        raise CodecError.new("Corrupt Avro xz block: #{message}")
      end
    end

    # :nodoc:
    # Encodes data as LZMA2 chunks.
    class Lzma2Encoder
      private HASH_BITS     = 16
      private SEARCH_DEPTH  = 32
      private GOOD_LENGTH   = 64
      private MAX_UNPACKED  = (1 << 21) - LzmaModel::MATCH_MAX
      private MAX_PACKED    = 1 << 16
      private SYMBOL_MARGIN = 64

      @model = LzmaModel.new
      @probs : Pointer(UInt16)
      @src = Bytes.empty
      # Positions by hash of the next 3 bytes, and the previous one for each position.
      @heads = Slice(Int32).new(1 << HASH_BITS, -1)
      @chain = Slice(Int32).empty
      @indexed = 0
      # Range coder.
      @chunk = RawBuffer.new
      @low = 0_u64
      @range = 0_u32
      @cache = 0_u8
      @pending = 0

      def initialize
        @probs = @model.probabilities
      end

      # Appends `src` to `dst`, followed by the end marker.
      def encode(src : Bytes, dst : RawBuffer) : Nil
        @src = src
        @heads.fill(-1)
        @chain = Slice(Int32).new(src.size) if @chain.size < src.size
        @indexed = 0
        @model.reset
        pos = 0
        # The next compressed chunk has to reset the state (1) or the dictionary (3).
        reset = 3
        while pos < src.size
          stop = encode_chunk(pos)
          packed = @chunk.size
          if packed <= MAX_PACKED && packed < stop - pos
            size = stop - pos - 1
            dst.write_byte((0x80 | (reset << 5) | (size >> 16)).to_u8)
            write_uint16(dst, size & 0xFFFF)
            write_uint16(dst, packed - 1)
            dst.write_byte(((@model.pb * 5 + @model.lp) * 9 + @model.lc).to_u8) if reset >= 2
            dst.write(@chunk.to_slice)
            reset = 0
          else
            # Stored chunks hold at most 64 KiB.
            from = pos
            while from < stop
              size = Math.min(stop - from, 1 << 16)
              dst.write_byte(reset == 3 ? 1_u8 : 2_u8)
              write_uint16(dst, size - 1)
              dst.write(src[from, size])
              from += size
              # Properties are still missing after storing the first chunk.
              reset = reset >= 2 ? 2 : 1
            end
            @model.reset
          end
          pos = stop
        end
        dst.write_byte(0_u8)
      end

      private def write_uint16(dst : RawBuffer, value : Int32) : Nil
        dst.write_byte((value >> 8).to_u8)
        dst.write_byte((value & 0xFF).to_u8)
      end

      # Encodes from `pos` until the chunk is full, and returns where it ends.
      private def encode_chunk(pos : Int32) : Int32
        @chunk.clear
        @low = 0_u64
        @range = UInt32::MAX
        @cache = 0_u8
        @pending = 1
        limit = Math.min(@src.size.to_i64, pos.to_i64 + MAX_UNPACKED).to_i32
        found = match(pos)
        while pos < limit && @chunk.size + @pending < MAX_PACKED - SYMBOL_MARGIN
          rep, rep_length = longest_rep(pos)
          distance, length = found
          if rep_length >= 2 && (rep_length + 1 >= length || (rep_length + 2 >= length && distance >= 512) ||
             (rep_length + 3 >= length && distance >= 32_768))
            put_rep(pos, rep, rep_length)
            pos += rep_length
            found = match(pos)
            next
          end
          if length >= 3 && length < GOOD_LENGTH
            # A longer match may start at the next byte.
            following = match(pos + 1)
            length = 0 if following[1] > length + 1 || (following[1] > length && following[0] < distance)
          end
          if length >= 3
            put_match(pos, distance, length)
            pos += length
            found = match(pos)
          else
            put_literal(pos)
            pos += 1
            found = following || match(pos)
          end
          following = nil
        end
        5.times { shift_low }
        pos
      end

      @[AlwaysInline]
      private def hash(ptr : Pointer(UInt8)) : Int32
        value = ptr[0].to_u32 | (ptr[1].to_u32 << 8) | (ptr[2].to_u32 << 16)
        ((value &* 2_654_435_761_u32) >> (32 - HASH_BITS)).to_i32!
      end

      # Returns the distance (less 1) and length of the longest match at `pos`.
      private def match(pos : Int32) : {Int32, Int32}
        available = Math.min(@src.size - pos, LzmaModel::MATCH_MAX)
        return {0, 0} if available < 3
        ptr = @src.to_unsafe
        heads = @heads.to_unsafe
        chain = @chain.to_unsafe
        while @indexed < pos
          slot = hash(ptr + @indexed)
          chain[@indexed] = heads[slot]
          heads[slot] = @indexed
          @indexed += 1
        end
        best = 0
        distance = 0
        candidate = heads[hash(ptr + pos)]
        SEARCH_DEPTH.times do
          break if candidate < 0
          if ptr[candidate + best] == ptr[pos + best]
            length = common_length(ptr + candidate, ptr + pos, available)
            # Short matches do not pay off at long distances.
            if length > best && (length > 3 || pos - candidate < 4096)
              best = length
              distance = pos - candidate - 1
              break if length == available || length >= GOOD_LENGTH
            end
          end
          candidate = chain[candidate]
        end
        {distance, best}
      end

      private def longest_rep(pos : Int32) : {Int32, Int32}
        available = Math.min(@src.size - pos, LzmaModel::MATCH_MAX)
        ptr = @src.to_unsafe
        rep = 0
        best = 0
        {@model.rep0, @model.rep1, @model.rep2, @model.rep3}.each_with_index do |distance, i|
          next if distance >= pos
          length = common_length(ptr + pos - distance - 1, ptr + pos, available)
          if length > best
            best = length
            rep = i
          end
        end
        {rep, best}
      end

      @[AlwaysInline]
      private def common_length(a : Pointer(UInt8), b : Pointer(UInt8), limit : Int32) : Int32
        length = 0
        while length < limit && a[length] == b[length]
          length += 1
        end
        length
      end

      @[AlwaysInline]
      private def shift_low : Nil
        if @low < 0xFF000000_u64 || @low > UInt32::MAX
          carry = (@low >> 32).to_u8!
          byte = @cache
          while @pending > 0
            @chunk.write_byte(byte &+ carry)
            byte = 0xFF_u8
            @pending -= 1
          end
          @cache = (@low >> 24).to_u8!
        end
        @pending += 1
        @low = (@low & 0x00FFFFFF) << 8
      end

      @[AlwaysInline]
      private def put_bit(index : Int32, bit : Int32) : Nil
        prob = @probs + index
        bound = (@range >> 11) &* prob.value
        if bit == 0
          @range = bound
          prob.value += (2048_u16 - prob.value) >> 5
        else
          @low += bound
          @range -= bound
          prob.value -= prob.value >> 5
        end
        if @range < 1_u32 << 24
          @range <<= 8
          shift_low
        end
      end

      private def put_tree(index : Int32, bits : Int32, value : Int32) : Nil
        symbol = 1
        (bits - 1).downto(0) do |i|
          bit = value.bit(i)
          put_bit(index + symbol, bit)
          symbol = (symbol << 1) | bit
        end
      end

      private def put_reverse_tree(index : Int32, bits : Int32, value : UInt32) : Nil
        symbol = 1
        bits.times do |i|
          bit = value.bit(i).to_i32
          put_bit(index + symbol, bit)
          symbol = (symbol << 1) | bit
        end
      end

      private def pos_state(pos : Int32) : Int32
        pos & ((1 << @model.pb) - 1)
      end

      private def put_literal(pos : Int32) : Nil
        model = @model
        ptr = @src.to_unsafe
        state = model.state
        byte = ptr[pos].to_i32
        repeated = model.rep0 < pos ? ptr[pos - 1 - model.rep0.to_i32].to_i32 : -1
        if repeated == byte && pos > 0 && state >= 7
          # The byte of the last match again.
          put_bit(LzmaModel::IS_MATCH + state * LzmaModel::POS_STATES + pos_state(pos), 1)
          put_bit(LzmaModel::IS_REP + state, 1)
          put_bit(LzmaModel::IS_REP0 + state, 0)
          put_bit(LzmaModel::IS_REP0LONG + state * LzmaModel::POS_STATES + pos_state(pos), 0)
          model.after_short_rep
          return
        end
        put_bit(LzmaModel::IS_MATCH + state * LzmaModel::POS_STATES + pos_state(pos), 0)
        index = model.literal(pos, pos > 0 ? ptr[pos - 1] : 0_u8)
        if state < 7
          put_tree(index, 8, byte)
        else
          put_matched_literal(index, byte, repeated)
        end
        model.after_literal
      end

      private def put_matched_literal(index : Int32, byte : Int32, expected : Int32) : Nil
        symbol = 1
        same = true
        7.downto(0) do |i|
          bit = byte.bit(i)
          if same
            match_bit = expected.bit(i)
            put_bit(index + 0x100 + (match_bit << 8) + symbol, bit)
            same = match_bit == bit
          else
            put_bit(index + symbol, bit)
          end
          symbol = (symbol << 1) | bit
        end
      end

      private def put_length(index : Int32, pos_state : Int32, length : Int32) : Nil
        value = length - LzmaModel::MATCH_MIN
        if value < 8
          put_bit(index, 0)
          put_tree(index + LzmaModel::LEN_LOW + pos_state * 8, 3, value)
        elsif value < 16
          put_bit(index, 1)
          put_bit(index + 1, 0)
          put_tree(index + LzmaModel::LEN_MID + pos_state * 8, 3, value - 8)
        else
          put_bit(index, 1)
          put_bit(index + 1, 1)
          put_tree(index + LzmaModel::LEN_HIGH, 8, value - 16)
        end
      end

      private def put_rep(pos : Int32, rep : Int32, length : Int32) : Nil
        model = @model
        state = model.state
        put_bit(LzmaModel::IS_MATCH + state * LzmaModel::POS_STATES + pos_state(pos), 1)
        put_bit(LzmaModel::IS_REP + state, 1)
        if rep == 0
          put_bit(LzmaModel::IS_REP0 + state, 0)
          put_bit(LzmaModel::IS_REP0LONG + state * LzmaModel::POS_STATES + pos_state(pos), 1)
        else
          put_bit(LzmaModel::IS_REP0 + state, 1)
          if rep == 1
            put_bit(LzmaModel::IS_REP1 + state, 0)
            distance = model.rep1
          else
            put_bit(LzmaModel::IS_REP1 + state, 1)
            put_bit(LzmaModel::IS_REP2 + state, rep - 2)
            distance = rep == 2 ? model.rep2 : model.rep3
            model.rep3 = model.rep2 if rep == 3
            model.rep2 = model.rep1
          end
          model.rep1 = model.rep0
          model.rep0 = distance
        end
        put_length(LzmaModel::REP_LEN, pos_state(pos), length)
        model.after_rep
      end

      private def put_match(pos : Int32, distance : Int32, length : Int32) : Nil
        model = @model
        state = model.state
        put_bit(LzmaModel::IS_MATCH + state * LzmaModel::POS_STATES + pos_state(pos), 1)
        put_bit(LzmaModel::IS_REP + state, 0)
        put_length(LzmaModel::MATCH_LEN, pos_state(pos), length)
        model.after_match
        model.rep3 = model.rep2
        model.rep2 = model.rep1
        model.rep1 = model.rep0
        model.rep0 = distance.to_u32

        slots = LzmaModel::SLOTS + Math.min(length - LzmaModel::MATCH_MIN, 3) * 64
        return put_tree(slots, 6, distance) if distance < 4
        highest = 31 - distance.leading_zeros_count
        slot = (highest << 1) | distance.bit(highest - 1)
        put_tree(slots, 6, slot)
        bits = highest - 1
        base = (2 | (slot & 1)) << bits
        rest = (distance - base).to_u32
        if slot < 14
          put_reverse_tree(LzmaModel::SPECIAL + base - slot, bits, rest)
        else
          (bits - 1).downto(4) do |i|
            @range >>= 1
            @low += @range if rest.bit(i) == 1
            if @range < 1_u32 << 24
              @range <<= 8
              shift_low
            end
          end
          put_reverse_tree(LzmaModel::ALIGN, 4, rest & 15)
        end
      end
    end
  end
end
