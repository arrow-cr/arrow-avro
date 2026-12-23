require "digest/crc32"
require "snappy"

module Arrow
  module Avro
    # Thin Avro OCF Snappy wrapper delegating block compression/decompression
    # to `::Snappy` and handling Apache Avro 1.11 4-byte big-endian IEEE CRC32
    # block framing.
    module SnappyCodec
      extend self

      HASH_BITS          = ::Snappy::HASH_BITS
      HASH_SIZE          = ::Snappy::HASH_SIZE
      MAX_BLOCK_SIZE     = ::Snappy::MAX_BLOCK_SIZE
      INPUT_MARGIN_BYTES = ::Snappy::INPUT_MARGIN_BYTES
      MAX_COPY_OFFSET    = ::Snappy::MAX_COPY_OFFSET

      @[AlwaysInline]
      def max_compressed_length(src_size : Int32) : Int32
        ::Snappy.max_compressed_length(src_size)
      end

      @[AlwaysInline]
      def uncompressed_length(src : Bytes) : Int32
        ::Snappy.uncompressed_length(src)
      rescue ex : ::Snappy::Error
        raise CodecError.new(ex.message)
      end

      def compress_avro_block(uncompressed : Bytes, hash_table : Slice(UInt16) | Slice(Int32) | Nil = nil) : Bytes
        result = Bytes.new(max_compressed_length(uncompressed.size) + 4)
        written = compress_into(uncompressed, result.to_unsafe, hash_table)
        crc = Digest::CRC32.checksum(uncompressed)
        IO::ByteFormat::BigEndian.encode(crc, result[written, 4])
        result[0, written + 4]
      end

      def decompress_avro_block(block : Bytes) : Bytes
        raise CodecError.new("Truncated Avro Snappy block (missing 4-byte CRC32)") if block.size < 4
        payload = block[0, block.size - 4]
        expected_crc = IO::ByteFormat::BigEndian.decode(UInt32, block[block.size - 4, 4])
        uncompressed = decompress(payload)
        actual_crc = Digest::CRC32.checksum(uncompressed)
        unless actual_crc == expected_crc
          raise CodecError.new(
            "Avro Snappy CRC32 mismatch: expected 0x#{expected_crc.to_s(16)}, got 0x#{actual_crc.to_s(16)}"
          )
        end
        uncompressed
      end

      def decompress(src : Bytes) : Bytes
        ::Snappy.decompress(src)
      rescue ex : ::Snappy::Error
        raise CodecError.new(ex.message)
      end

      # Decompresses a Snappy block directly into `dst_ptr` (capacity >= `dst_cap`).
      # Returns the exact number of uncompressed bytes written.
      def decompress_into(src : Bytes, dst_ptr : Pointer(UInt8), dst_cap : Int32) : Int32
        ::Snappy.decompress_into(src, dst_ptr, dst_cap)
      rescue ex : ::Snappy::Error
        raise CodecError.new(ex.message)
      end

      def compress(src : Bytes) : Bytes
        ::Snappy.compress(src)
      end

      # Compresses `src` directly into `dst_ptr` (capacity >= `max_compressed_length(src.size)`).
      # Optional `hash_table` (`Slice(UInt16)` of size >= `HASH_SIZE`) avoids pool lookup overhead.
      def compress_into(
        src : Bytes,
        dst_ptr : Pointer(UInt8),
        hash_table : Slice(UInt16) | Slice(Int32) | Nil = nil,
      ) : Int32
        ht = case hash_table
             when Slice(UInt16)
               hash_table
             when Slice(Int32)
               if hash_table.size * 2 >= HASH_SIZE
                 Slice(UInt16).new(hash_table.to_unsafe.as(Pointer(UInt16)), hash_table.size * 2)
               else
                 nil
               end
             else
               nil
             end
        ::Snappy.compress_into(src, dst_ptr, ht)
      rescue ex : ::Snappy::Error
        raise CodecError.new(ex.message)
      end
    end
  end
end
