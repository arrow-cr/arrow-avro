require "./raw_buffer"
require "./suffix_array"

module Arrow
  module Avro
    # :nodoc:
    # bzip2 streams.
    class Bzip2Codec
      private BLOCK_MAGIC     = 0x314159265359_u64
      private END_MAGIC       = 0x177245385090_u64
      private GROUP_SIZE      =                 50
      private MAX_TABLES      =                  6
      private MAX_CODE_LENGTH =                 20
      private MAX_SYMBOLS     =                258
      private MAX_SELECTORS   =             18_002
      private LEVEL           =                  9

      private CRC_TABLE = begin
        table = StaticArray(UInt32, 256).new(0_u32)
        256.times do |i|
          crc = i.to_u32 << 24
          8.times { crc = crc.bit(31) == 1 ? (crc << 1) ^ 0x04C11DB7_u32 : crc << 1 }
          table[i] = crc
        end
        table
      end

      # Kept for the next block, as its table alone takes 3.6 MB.
      @decoder : Decoder?

      # Appends the compressed form of `src` to `dst`.
      def compress(src : Bytes, dst : RawBuffer) : Nil
        Encoder.new(dst).encode(src)
      end

      # Appends the decompressed form of `src` to `dst`, up to its limit.
      def decompress(src : Bytes, dst : RawBuffer) : Nil
        raise CodecError.new("Empty Avro bzip2 block") if src.empty?
        decoder = @decoder ||= Decoder.new
        decoder.start(src, dst)
        # Streams may be concatenated.
        while decoder.next_stream
        end
      end

      @[AlwaysInline]
      protected def self.crc(crc : UInt32, byte : UInt8) : UInt32
        (crc << 8) ^ CRC_TABLE.to_unsafe[(crc >> 24) ^ byte]
      end

      # Moves symbol `index` of `symbols` to the front and returns it.
      @[AlwaysInline]
      protected def self.move_to_front(symbols : Pointer(UInt8), index : Int32) : UInt8
        symbol = symbols[index]
        i = index
        while i > 0
          symbols[i] = symbols[i - 1]
          i -= 1
        end
        symbols[0] = symbol
        symbol
      end

      private class Decoder
        @pos = 0
        @bits = 0_u64
        @bit_count = 0
        @block_size = 0
        # Decoding tables, indexed by table and then by code length or rank.
        @limits = Slice(Int32).new(MAX_TABLES * (MAX_CODE_LENGTH + 2))
        @bases = Slice(Int32).new(MAX_TABLES * (MAX_CODE_LENGTH + 2))
        @ranks = Slice(Int32).new(MAX_TABLES * MAX_SYMBOLS)
        @shortest = Slice(Int32).new(MAX_TABLES)
        @selectors = Bytes.new(MAX_SELECTORS)
        @links = Slice(UInt32).empty

        @src = Bytes.empty
        @dst = RawBuffer.new

        def start(@src : Bytes, @dst : RawBuffer) : Nil
          @pos = 0
          @bits = 0_u64
          @bit_count = 0
        end

        # Decodes a stream, and returns `false` if there is none.
        def next_stream : Bool
          @bit_count -= @bit_count & 7
          return false if @pos == @src.size && @bit_count == 0
          level = read_bits(8).to_i32 - '0'.ord if read_bits(24) == 0x425A68
          corrupt!("no bzip2 header") unless level && 1 <= level <= 9
          @block_size = level * 100_000
          combined = 0_u32
          loop do
            case (read_bits(24).to_u64 << 24) | read_bits(24)
            when BLOCK_MAGIC
              crc = read_block
              combined = combined.rotate_left(1) ^ crc
            when END_MAGIC
              corrupt!("checksum mismatch") unless read_bits(32) == combined
              return true
            else
              corrupt!("no block header")
            end
          end
        end

        @[AlwaysInline]
        private def refill : Nil
          while @bit_count <= 56 && @pos < @src.size
            @bits = (@bits << 8) | @src.to_unsafe[@pos]
            @pos += 1
            @bit_count += 8
          end
        end

        @[AlwaysInline]
        private def read_bits(count : Int32) : UInt32
          if @bit_count < count
            refill
            corrupt!("truncated") if @bit_count < count
          end
          @bit_count -= count
          ((@bits >> @bit_count) & ((1_u64 << count) - 1)).to_u32!
        end

        private def read_block : UInt32
          expected = read_bits(32)
          corrupt!("randomised blocks are not supported") if read_bits(1) == 1
          origin = read_bits(24).to_i32
          symbols = read_symbols
          alphabet = symbols[1] + 2
          tables = read_bits(3).to_i32
          corrupt!("#{tables} code tables") unless 2 <= tables <= MAX_TABLES
          selectors = read_selectors(tables)
          tables.times { |table| read_table(table, alphabet) }

          counts = StaticArray(Int32, 256).new(0)
          size = read_moves(symbols[0], alphabet, selectors, counts.to_unsafe)
          corrupt!("origin #{origin} of #{size}") unless origin < size
          link(size, counts.to_unsafe)
          crc = write_runs(size, origin)
          corrupt!("checksum mismatch") unless crc == expected
          crc
        end

        # Reads the bytes used in the block.
        private def read_symbols : {StaticArray(UInt8, 256), Int32}
          symbols = StaticArray(UInt8, 256).new(0_u8)
          count = 0
          ranges = read_bits(16)
          16.times do |i|
            next if ranges.bit(15 - i) == 0
            used = read_bits(16)
            16.times do |j|
              next if used.bit(15 - j) == 0
              symbols[count] = (i * 16 + j).to_u8
              count += 1
            end
          end
          corrupt!("no symbols") if count == 0
          {symbols, count}
        end

        private def read_selectors(tables : Int32) : Int32
          count = read_bits(15).to_i32
          corrupt!("no selectors") if count == 0
          order = StaticArray(UInt8, 6).new(&.to_u8)
          count.times do |i|
            index = 0
            while read_bits(1) == 1
              index += 1
              corrupt!("selector #{index} of #{tables} tables") if index >= tables
            end
            table = Bzip2Codec.move_to_front(order.to_unsafe, index)
            # Some encoders write more selectors than a block can use.
            @selectors[i] = table if i < MAX_SELECTORS
          end
          Math.min(count, MAX_SELECTORS)
        end

        private def read_table(table : Int32, alphabet : Int32) : Nil
          lengths = StaticArray(Int32, 258).new(0)
          length = read_bits(5).to_i32
          alphabet.times do |symbol|
            loop do
              corrupt!("code length #{length}") unless 1 <= length <= MAX_CODE_LENGTH
              break if read_bits(1) == 0
              length += read_bits(1) == 0 ? 1 : -1
            end
            lengths[symbol] = length
          end

          counts = StaticArray(Int32, 22).new(0)
          alphabet.times { |symbol| counts[lengths[symbol]] += 1 }
          offset = table * (MAX_CODE_LENGTH + 2)
          code = 0
          rank = 0
          shortest = 0
          (1..MAX_CODE_LENGTH).each do |len|
            shortest = len if shortest == 0 && counts[len] > 0
            # Codes of this length are below the limit; their rank is code - base.
            @bases[offset + len] = code - rank
            code += counts[len]
            rank += counts[len]
            @limits[offset + len] = code
            corrupt!("oversubscribed codes") if code > 1 << len
            code <<= 1
          end
          @shortest[table] = shortest
          rank = table * MAX_SYMBOLS
          (1..MAX_CODE_LENGTH).each do |len|
            alphabet.times do |symbol|
              next unless lengths[symbol] == len
              @ranks[rank] = symbol
              rank += 1
            end
          end
        end

        @[AlwaysInline]
        private def read_code(table : Int32) : Int32
          refill if @bit_count < MAX_CODE_LENGTH
          offset = table * (MAX_CODE_LENGTH + 2)
          length = @shortest.to_unsafe[table]
          limits = @limits.to_unsafe + offset
          while length <= MAX_CODE_LENGTH
            corrupt!("truncated") if length > @bit_count
            code = ((@bits >> (@bit_count - length)) & ((1_u64 << length) - 1)).to_i32!
            if code < limits[length]
              @bit_count -= length
              return @ranks.to_unsafe[table * MAX_SYMBOLS + code - @bases.to_unsafe[offset + length]]
            end
            length += 1
          end
          corrupt!("invalid code")
        end

        # Reads the last column of the sorted rotations into the low bytes of
        # `@links`, counting each byte, and returns its size.
        private def read_moves(symbols : StaticArray(UInt8, 256), alphabet : Int32, selectors : Int32, counts : Pointer(Int32)) : Int32
          @links = Slice(UInt32).new(@block_size) if @links.size < @block_size
          links = @links.to_unsafe
          front = symbols.to_unsafe
          end_of_block = alphabet - 1
          size = 0
          run = 0
          weight = 1
          selectors.times do |group|
            table = @selectors.to_unsafe[group].to_i32
            GROUP_SIZE.times do
              code = read_code(table)
              if code <= 1
                # A run of the front symbol, in bijective base 2.
                run += weight << code
                weight <<= 1
                corrupt!("block is too large") if run > @block_size
                next
              end
              if run > 0
                corrupt!("block is too large") if run > @block_size - size
                byte = front[0]
                counts[byte] += run
                run.times do
                  links[size] = byte.to_u32
                  size += 1
                end
                run = 0
                weight = 1
              end
              return size if code == end_of_block
              corrupt!("block is too large") if size >= @block_size
              byte = Bzip2Codec.move_to_front(front, code - 1)
              counts[byte] += 1
              links[size] = byte.to_u32
              size += 1
            end
          end
          corrupt!("no end of block")
        end

        # Adds to each byte the row of the rotation that starts one byte later.
        private def link(size : Int32, counts : Pointer(Int32)) : Nil
          sum = 0
          256.times do |i|
            count = counts[i]
            counts[i] = sum
            sum += count
          end
          links = @links.to_unsafe
          size.times do |i|
            byte = links[i] & 0xFF
            links[counts[byte]] |= i.to_u32 << 8
            counts[byte] += 1
          end
        end

        # Follows the links from `origin`, expands runs, and returns their checksum.
        private def write_runs(size : Int32, origin : Int32) : UInt32
          links = @links.to_unsafe
          crc = 0xFFFFFFFF_u32
          at = links[origin] >> 8
          previous = -1
          repeated = 0
          left = size
          while left > 0
            # Runs of 4 are followed by a count, so 5 bytes give at most 259.
            batch = Math.min(left, 4096)
            room = Math.min(batch * 52 + 259, @dst.room)
            out = @dst.reserve(room)
            written = 0
            batch.times do
              link = links[at]
              byte = (link & 0xFF).to_u8!
              at = link >> 8
              if repeated == 4
                @dst.reserve(room + 1) if byte > room - written
                byte_run = previous.to_u8!
                byte.times do
                  out[written] = byte_run
                  written += 1
                  crc = Bzip2Codec.crc(crc, byte_run)
                end
                repeated = 0
                previous = -1
                next
              end
              if byte == previous
                repeated += 1
              else
                repeated = 1
                previous = byte.to_i32
              end
              @dst.reserve(room + 1) if written == room
              out[written] = byte
              written += 1
              crc = Bzip2Codec.crc(crc, byte)
            end
            @dst.advance(written)
            left -= batch
          end
          ~crc
        end

        private def corrupt!(message : ::String) : NoReturn
          raise CodecError.new("Corrupt Avro bzip2 block: #{message}")
        end
      end

      private class Encoder
        BLOCK_CAPACITY = LEVEL * 100_000 - 19

        @bits = 0_u64
        @bit_count = 0
        # The block after run-length encoding, followed by a copy of it.
        @block = Bytes.empty
        @order = Slice(Int32).empty
        # Move-to-front positions with their runs encoded, and how often each occurs.
        @codes = Slice(UInt16).empty
        @selectors = Bytes.empty

        def initialize(@dst : RawBuffer)
        end

        def encode(src : Bytes) : Nil
          put_bits(24, 0x425A68)
          put_bits(8, '0'.ord + LEVEL)
          # Run-length encoding adds at most a quarter.
          capacity = Math.min(src.size.to_i64 + src.size // 4 + 1, BLOCK_CAPACITY.to_i64).to_i32
          @block = Bytes.new(capacity * 2)
          @order = Slice(Int32).new(capacity * 2)
          @codes = Slice(UInt16).new(capacity + 1)
          @selectors = Bytes.new(capacity // GROUP_SIZE + 1)
          combined = 0_u32
          pos = 0
          while pos < src.size
            pos, size, crc = fill_block(src, pos, capacity)
            combined = combined.rotate_left(1) ^ crc
            write_block(size, crc)
          end
          put_bits(24, (END_MAGIC >> 24).to_i64)
          put_bits(24, (END_MAGIC & 0xFFFFFF).to_i64)
          put_bits(32, combined.to_i64)
          put_bits(7, 0)
          flush_bytes
        end

        @[AlwaysInline]
        private def put_bits(count : Int32, value : Int) : Nil
          flush_bytes if @bit_count + count > 64
          @bits = (@bits << count) | value.to_u64!
          @bit_count += count
        end

        private def flush_bytes : Nil
          while @bit_count >= 8
            @bit_count -= 8
            @dst.write_byte((@bits >> @bit_count).to_u8!)
          end
        end

        # Run-length encodes a block from `pos`. Returns the next position, the size
        # of the block, and the checksum of what it holds.
        private def fill_block(src : Bytes, pos : Int32, capacity : Int32) : {Int32, Int32, UInt32}
          ptr = src.to_unsafe
          block = @block.to_unsafe
          crc = 0xFFFFFFFF_u32
          size = 0
          while pos < src.size
            byte = ptr[pos]
            run = 1
            longest = Math.min(255 + 4, src.size - pos)
            while run < longest && ptr[pos + run] == byte
              run += 1
            end
            break if size + Math.min(run, 5) > capacity
            run.times { crc = Bzip2Codec.crc(crc, byte) }
            Math.min(run, 4).times do
              block[size] = byte
              size += 1
            end
            if run >= 4
              block[size] = (run - 4).to_u8
              size += 1
            end
            pos += run
          end
          {pos, size, ~crc}
        end

        private def write_block(size : Int32, crc : UInt32) : Nil
          put_bits(24, (BLOCK_MAGIC >> 24).to_i64)
          put_bits(24, (BLOCK_MAGIC & 0xFFFFFF).to_i64)
          put_bits(32, crc.to_i64)
          put_bits(1, 0)

          # Sorting the suffixes of the doubled block sorts the rotations of the block.
          block = @block.to_unsafe
          (block + size).copy_from(block, size)
          order = @order.to_unsafe
          SuffixArray.sort(block, size * 2, 256, order)
          rows = 0
          origin = 0
          (size * 2).times do |i|
            pos = order[i]
            next if pos >= size
            origin = rows if pos == 0
            order[rows] = pos
            rows += 1
          end
          put_bits(24, origin)

          used = StaticArray(Bool, 256).new(false)
          size.times { |i| used[block[i]] = true }
          ranges = 0
          16.times { |i| ranges |= 0x8000 >> i if (0...16).any? { |j| used[i * 16 + j] } }
          put_bits(16, ranges)
          16.times do |i|
            next if ranges.bit(15 - i) == 0
            put_bits(16, (0...16).reduce(0) { |bits, j| used[i * 16 + j] ? bits | (0x8000 >> j) : bits })
          end

          frequencies = StaticArray(Int32, 258).new(0)
          count, alphabet = move_to_front(size, used, frequencies.to_unsafe)
          write_codes(count, alphabet, frequencies.to_unsafe)
        end

        # Turns the last column of the sorted rotations into codes. Returns their
        # number and the size of their alphabet.
        private def move_to_front(size : Int32, used : StaticArray(Bool, 256), frequencies : Pointer(Int32)) : {Int32, Int32}
          front = StaticArray(UInt8, 256).new(0_u8)
          symbols = 0
          256.times do |i|
            next unless used[i]
            front[symbols] = i.to_u8
            symbols += 1
          end
          block = @block.to_unsafe
          order = @order.to_unsafe
          count = 0
          run = 0
          size.times do |i|
            pos = order[i]
            byte = block[pos == 0 ? size - 1 : pos - 1]
            if byte == front[0]
              run += 1
              next
            end
            count = put_run(count, run, frequencies)
            run = 0
            index = 1
            while front.to_unsafe[index] != byte
              index += 1
            end
            Bzip2Codec.move_to_front(front.to_unsafe, index)
            count = put_code(count, index + 1, frequencies)
          end
          count = put_run(count, run, frequencies)
          count = put_code(count, symbols + 1, frequencies)
          {count, symbols + 2}
        end

        @[AlwaysInline]
        private def put_code(count : Int32, code : Int32, frequencies : Pointer(Int32)) : Int32
          @codes.to_unsafe[count] = code.to_u16
          frequencies[code] += 1
          count + 1
        end

        private def put_run(count : Int32, run : Int32, frequencies : Pointer(Int32)) : Int32
          while run > 0
            count = put_code(count, 1 - (run & 1), frequencies)
            run = (run - 1) >> 1
          end
          count
        end

        # Writes the codes in groups that each use the best of several tables.
        private def write_codes(count : Int32, alphabet : Int32, frequencies : Pointer(Int32)) : Nil
          tables = case count
                   when ...200  then 2
                   when ...600  then 3
                   when ...1200 then 4
                   when ...2400 then 5
                   else              6
                   end
          lengths = Array(StaticArray(UInt8, 258)).new(tables) { StaticArray(UInt8, 258).new(0_u8) }
          assign_ranges(lengths, count, alphabet, frequencies)
          groups = (count + GROUP_SIZE - 1) // GROUP_SIZE
          4.times do
            usage = Array(StaticArray(Int32, 258)).new(tables) { StaticArray(Int32, 258).new(0) }
            groups.times do |group|
              table = cheapest_table(lengths, group, count)
              @selectors[group] = table.to_u8
              counts = (usage.to_unsafe + table).as(Pointer(Int32))
              each_code(group, count) { |code| counts[code] += 1 }
            end
            tables.times { |table| code_lengths(usage.to_unsafe + table, alphabet, lengths.to_unsafe + table) }
          end

          put_bits(3, tables)
          put_bits(15, groups)
          order = StaticArray(UInt8, 6).new(&.to_u8)
          groups.times do |group|
            index = order.index!(@selectors[group])
            Bzip2Codec.move_to_front(order.to_unsafe, index)
            put_bits(index + 1, (1 << (index + 1)) - 2)
          end
          tables.times { |table| write_table(lengths[table], alphabet) }
          codes = lengths.map { |table| assign_codes(table, alphabet) }
          groups.times do |group|
            table = @selectors[group]
            sizes = (lengths.to_unsafe + table).as(Pointer(UInt8))
            values = (codes.to_unsafe + table).as(Pointer(UInt32))
            each_code(group, count) do |code|
              put_bits(sizes[code].to_i32, values[code])
            end
          end
        end

        @[AlwaysInline]
        private def each_code(group : Int32, count : Int32, & : UInt16 ->) : Nil
          i = group * GROUP_SIZE
          stop = Math.min(i + GROUP_SIZE, count)
          while i < stop
            yield @codes.to_unsafe[i]
            i += 1
          end
        end

        private def cheapest_table(lengths : Array(StaticArray(UInt8, 258)), group : Int32, count : Int32) : Int32
          best = 0
          lowest = Int32::MAX
          lengths.size.times do |table|
            cost = 0
            costs = (lengths.to_unsafe + table).as(Pointer(UInt8))
            each_code(group, count) { |code| cost &+= costs[code] }
            if cost < lowest
              lowest = cost
              best = table
            end
          end
          best
        end

        # Starts with tables that each prefer a range of about equally many codes.
        private def assign_ranges(lengths : Array(StaticArray(UInt8, 258)), count : Int32, alphabet : Int32, frequencies : Pointer(Int32)) : Nil
          left = count
          from = 0
          lengths.size.times do |table|
            target = left // (lengths.size - table)
            to = from
            sum = 0
            while to < alphabet && (sum < target || to == from)
              sum += frequencies[to]
              to += 1
            end
            costs = (lengths.to_unsafe + table).as(Pointer(UInt8))
            alphabet.times { |code| costs[code] = from <= code < to ? 0_u8 : 15_u8 }
            from = Math.min(to, alphabet - 1)
            left -= sum
          end
        end

        # Computes Huffman code lengths of at most 17 bits, as bzip2 itself writes.
        private def code_lengths(usage : Pointer(StaticArray(Int32, 258)), alphabet : Int32, lengths : Pointer(StaticArray(UInt8, 258))) : Nil
          weights = Array(Int32).new(alphabet) { |code| Math.max(usage.value.to_unsafe[code], 1) }
          loop do
            longest = huffman(weights, lengths.value.to_unsafe)
            return if longest <= 17
            weights.map! { |weight| weight // 2 + 1 }
          end
        end

        private def huffman(weights : Array(Int32), lengths : Pointer(UInt8)) : Int32
          size = weights.size
          leaves = Array(Int32).new(size, &.itself).sort_by! { |code| {weights[code], code} }
          sums = Array(Int64).new(size - 1)
          parents = Array(Int32).new(size * 2 - 1, 0)
          leaf = 0
          node = 0
          take = -> do
            if leaf < size && (node >= sums.size || weights[leaves[leaf]] <= sums[node])
              leaf += 1
              {leaves[leaf - 1], weights[leaves[leaf - 1]].to_i64}
            else
              node += 1
              {size + node - 1, sums[node - 1]}
            end
          end
          (size - 1).times do |i|
            a, first = take.call
            b, second = take.call
            parents[a] = parents[b] = size + i
            sums << first + second
          end
          depths = Array(Int32).new(size * 2 - 1, 0)
          (size * 2 - 3).downto(0) { |i| depths[i] = depths[parents[i]] + 1 }
          longest = 0
          size.times do |code|
            longest = Math.max(longest, depths[code])
            lengths[code] = Math.min(depths[code], 255).to_u8
          end
          longest
        end

        private def assign_codes(lengths : StaticArray(UInt8, 258), alphabet : Int32) : StaticArray(UInt32, 258)
          codes = StaticArray(UInt32, 258).new(0_u32)
          code = 0_u32
          (1..17).each do |length|
            alphabet.times do |symbol|
              next unless lengths[symbol] == length
              codes[symbol] = code
              code += 1
            end
            code <<= 1
          end
          codes
        end

        private def write_table(lengths : StaticArray(UInt8, 258), alphabet : Int32) : Nil
          length = lengths[0].to_i32
          put_bits(5, length)
          alphabet.times do |symbol|
            while length < lengths[symbol]
              put_bits(2, 2)
              length += 1
            end
            while length > lengths[symbol]
              put_bits(2, 3)
              length -= 1
            end
            put_bits(1, 0)
          end
        end
      end
    end
  end
end
