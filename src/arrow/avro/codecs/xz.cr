require "digest/crc32"
require "digest/sha256"
require "./lzma"

module Arrow
  module Avro
    # :nodoc:
    # xz streams with the LZMA2 filter.
    class XzCodec
      private MAGIC        = Bytes[0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00]
      private FOOTER_MAGIC = "YZ".to_slice
      private LZMA2        = 0x21_u64

      # Types of integrity checks, and their sizes.
      private CHECK_NONE   =  0
      private CHECK_CRC32  =  1
      private CHECK_CRC64  =  4
      private CHECK_SHA256 = 10
      private CHECK_SIZES  = [0, 4, 4, 4, 8, 8, 8, 16, 16, 16, 32, 32, 32, 64, 64, 64]

      private CRC64_TABLE = begin
        table = StaticArray(UInt64, 256).new(0_u64)
        256.times do |i|
          crc = i.to_u64
          8.times { crc = crc.odd? ? (crc >> 1) ^ 0xC96C5795D7870F42_u64 : crc >> 1 }
          table[i] = crc
        end
        table
      end

      @encoder : Lzma2Encoder?
      @decoder : Lzma2Decoder?

      # Appends the compressed form of `src` to `dst`.
      def compress(src : Bytes, dst : RawBuffer) : Nil
        flags = Bytes[0, CHECK_CRC64]
        dst.write(MAGIC)
        dst.write(flags)
        dst.write_bytes(Digest::CRC32.checksum(flags), IO::ByteFormat::LittleEndian)

        index = IO::Memory.new
        index.write_byte(0_u8)
        write_varint(index, src.empty? ? 0_u64 : 1_u64)
        unless src.empty?
          start = dst.size
          write_block_header(src.size, dst)
          (@encoder ||= Lzma2Encoder.new).encode(src, dst)
          # The size of a block excludes its padding.
          write_varint(index, (dst.size - start + 8).to_u64)
          write_varint(index, src.size.to_u64)
          while (dst.size - start) % 4 != 0
            dst.write_byte(0_u8)
          end
          dst.write_bytes(crc64(src), IO::ByteFormat::LittleEndian)
        end
        while index.size % 4 != 0
          index.write_byte(0_u8)
        end
        dst.write(index.to_slice)
        dst.write_bytes(Digest::CRC32.checksum(index.to_slice), IO::ByteFormat::LittleEndian)

        footer = IO::Memory.new(6)
        footer.write_bytes((index.size // 4).to_u32, IO::ByteFormat::LittleEndian)
        footer.write(flags)
        dst.write_bytes(Digest::CRC32.checksum(footer.to_slice), IO::ByteFormat::LittleEndian)
        dst.write(footer.to_slice)
        dst.write(FOOTER_MAGIC)
      end

      # Appends the decompressed form of `src` to `dst`, up to its limit.
      def decompress(src : Bytes, dst : RawBuffer) : Nil
        pos = 0
        loop do
          pos = read_stream(src, pos, dst)
          # Streams may be padded and concatenated.
          padding = pos
          while pos < src.size && src[pos] == 0
            pos += 1
          end
          corrupt!("stream padding") unless (pos - padding) % 4 == 0
          return if pos == src.size
        end
      end

      private def write_block_header(size : Int32, dst : RawBuffer) : Nil
        header = IO::Memory.new(12)
        header.write_byte(2_u8) # (size of the header / 4) - 1
        header.write_byte(0_u8) # one filter, no sizes
        write_varint(header, LZMA2)
        write_varint(header, 1_u64)
        bits = 0
        while dictionary_size(bits) < size
          bits += 1
        end
        header.write_byte(bits.to_u8)
        3.times { header.write_byte(0_u8) }
        dst.write(header.to_slice)
        dst.write_bytes(Digest::CRC32.checksum(header.to_slice), IO::ByteFormat::LittleEndian)
      end

      private def dictionary_size(bits : Int32) : UInt32
        bits == 40 ? UInt32::MAX : (2_u32 | (bits & 1)) << (bits // 2 + 11)
      end

      private def write_varint(io : IO, value : UInt64) : Nil
        while value >= 0x80
          io.write_byte((value & 0x7F | 0x80).to_u8)
          value >>= 7
        end
        io.write_byte(value.to_u8)
      end

      private def crc64(bytes : Bytes) : UInt64
        crc = UInt64::MAX
        bytes.each { |byte| crc = CRC64_TABLE.to_unsafe[(crc.to_u8! ^ byte)] ^ (crc >> 8) }
        ~crc
      end

      private def read_stream(src : Bytes, pos : Int32, dst : RawBuffer) : Int32
        corrupt!("no xz header") unless take(src, pos, 6) == MAGIC
        flags = take(src, pos + 6, 2)
        verify_crc32(src, pos + 6, 2)
        corrupt!("stream flags") unless flags[0] == 0 && flags[1] < 16
        check = flags[1].to_i32
        pos += 12

        blocks = [] of {UInt64, UInt64}
        while take(src, pos, 1)[0] != 0
          start = pos
          written = dst.size
          pos = read_block(src, pos, dst)
          unpadded = pos - start + CHECK_SIZES[check]
          while (pos - start) % 4 != 0
            corrupt!("block padding") unless take(src, pos, 1)[0] == 0
            pos += 1
          end
          verify_check(check, take(src, pos, CHECK_SIZES[check]), dst.to_slice + written)
          pos += CHECK_SIZES[check]
          blocks << {unpadded.to_u64, (dst.size - written).to_u64}
        end

        start = pos
        count, pos = read_varint(src, pos + 1)
        corrupt!("index") unless count == blocks.size
        blocks.each do |block|
          unpadded, pos = read_varint(src, pos)
          size, pos = read_varint(src, pos)
          corrupt!("index") unless {unpadded, size} == block
        end
        while (pos - start) % 4 != 0
          corrupt!("index padding") unless take(src, pos, 1)[0] == 0
          pos += 1
        end
        verify_crc32(src, start, pos - start)
        size = pos + 4 - start
        pos += 4

        footer = take(src, pos, 12)
        corrupt!("footer") unless footer[10, 2] == FOOTER_MAGIC && footer[8, 2] == flags
        corrupt!("footer checksum") unless uint32(footer, 0) == Digest::CRC32.checksum(footer[4, 6])
        corrupt!("index size") unless (uint32(footer, 4).to_i64 + 1) * 4 == size
        pos + 12
      end

      private def read_block(src : Bytes, pos : Int32, dst : RawBuffer) : Int32
        start = pos
        size = (src[pos].to_i32 + 1) * 4
        header = take(src, pos, size)
        verify_crc32(src, pos, size - 4)
        flags = header[1]
        corrupt!("block flags") unless flags & 0x3C == 0
        raise CodecError.new("Avro xz blocks with filters other than LZMA2 are not supported") unless flags & 3 == 0
        pos += 2
        packed, pos = read_varint(src, pos) if flags.bit(6) == 1
        unpacked, pos = read_varint(src, pos) if flags.bit(7) == 1
        filter, pos = read_varint(src, pos)
        raise CodecError.new("Avro xz filter #{filter} is not supported") unless filter == LZMA2
        properties, pos = read_varint(src, pos)
        bits = take(src, pos, 1)[0]
        corrupt!("dictionary size") unless properties == 1 && bits <= 40
        pos += 1
        corrupt!("block header") unless pos <= start + size - 4 && src[pos...start + size - 4].all?(&.zero?)

        data = start + size
        written = dst.size
        pos = (@decoder ||= Lzma2Decoder.new).decode(src, data, dst, dictionary_size(bits.to_i32))
        corrupt!("block size") if packed && packed != pos - data
        corrupt!("block size") if unpacked && unpacked != dst.size - written
        pos
      end

      private def take(src : Bytes, pos : Int32, size : Int32) : Bytes
        corrupt!("truncated") if size > src.size - pos
        src[pos, size]
      end

      private def uint32(bytes : Bytes, pos : Int32) : UInt32
        IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos, 4])
      end

      private def read_varint(src : Bytes, pos : Int32) : {UInt64, Int32}
        value = 0_u64
        9.times do |i|
          byte = take(src, pos + i, 1)[0]
          value |= (byte & 0x7F).to_u64 << (i * 7)
          return {value, pos + i + 1} if byte < 0x80
        end
        corrupt!("integer")
      end

      # Verifies the CRC32 stored after `size` bytes from `pos`.
      private def verify_crc32(src : Bytes, pos : Int32, size : Int32) : Nil
        stored = uint32(take(src, pos + size, 4), 0)
        corrupt!("header checksum") unless stored == Digest::CRC32.checksum(src[pos, size])
      end

      private def verify_check(check : Int32, stored : Bytes, data : Bytes) : Nil
        valid = case check
                when CHECK_CRC32  then uint32(stored, 0) == Digest::CRC32.checksum(data)
                when CHECK_CRC64  then IO::ByteFormat::LittleEndian.decode(UInt64, stored) == crc64(data)
                when CHECK_SHA256 then stored == Digest::SHA256.digest(data)
                else                   true # none, or one of the reserved types
                end
        corrupt!("checksum mismatch") unless valid
      end

      private def corrupt!(message : ::String) : NoReturn
        raise CodecError.new("Corrupt Avro xz block: #{message}")
      end
    end
  end
end
