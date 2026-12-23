require "digest/crc32"
require "snappy"

module Arrow
  module Avro
    # Apache Avro 1.11 OCF Snappy framing helper (raw `::Snappy` block +
    # trailing 4-byte big-endian IEEE CRC32 checksum).
    module SnappyCodec
      extend self

      def compress_avro_block(uncompressed : Bytes, hash_table : Slice(UInt16)? = nil) : Bytes
        result = Bytes.new(::Snappy.max_compressed_length(uncompressed.size) + 4)
        written = ::Snappy.compress_into(uncompressed, result.to_unsafe, hash_table)
        crc = Digest::CRC32.checksum(uncompressed)
        IO::ByteFormat::BigEndian.encode(crc, result[written, 4])
        result[0, written + 4]
      rescue ex : ::Snappy::Error
        raise CodecError.new(ex.message)
      end

      def decompress_avro_block(block : Bytes) : Bytes
        raise CodecError.new("Truncated Avro Snappy block (missing 4-byte CRC32)") if block.size < 4
        payload = block[0, block.size - 4]
        expected_crc = IO::ByteFormat::BigEndian.decode(UInt32, block[block.size - 4, 4])
        uncompressed = begin
          ::Snappy.decompress(payload)
        rescue ex : ::Snappy::Error
          raise CodecError.new(ex.message)
        end
        actual_crc = Digest::CRC32.checksum(uncompressed)
        unless actual_crc == expected_crc
          raise CodecError.new(
            "Avro Snappy CRC32 mismatch: expected 0x#{expected_crc.to_s(16)}, got 0x#{actual_crc.to_s(16)}"
          )
        end
        uncompressed
      end
    end
  end
end
