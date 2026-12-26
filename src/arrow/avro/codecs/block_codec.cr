require "../snappy"
require "./bzip2"
require "./deflate"
require "./xz"
require "./zstandard"

module Arrow
  module Avro
    # :nodoc:
    # Compresses and decompresses the blocks of one file, reusing state and buffers.
    class BlockCodec
      @buffer = RawBuffer.new
      @snappy_table : Slice(UInt16)? = nil
      @deflate : DeflateCodec? = nil
      @zstandard : ZstandardCodec? = nil
      @bzip2 : Bzip2Codec? = nil
      @xz : XzCodec? = nil

      # `max_size` limits the size of a decompressed block. `level` is one that
      # `OcfCodec#levels` allows, or `nil` for the default of the codec.
      def initialize(@codec : OcfCodec, @max_size : Int32 = Int32::MAX, @level : Int32? = nil)
        return unless level = @level
        levels = @codec.levels || raise ArgumentError.new("The Avro codec #{@codec.avro_name} has no compression levels")
        return if levels.includes?(level)
        raise ArgumentError.new("Compression level #{level} of the Avro codec #{@codec.avro_name} is not in #{levels}")
      end

      # Returns the compressed form of `src`, which is valid until the next call.
      def compress(src : Bytes) : Bytes
        return src if @codec.null?
        buffer = @buffer
        buffer.clear
        buffer.limit = Int32::MAX
        case @codec
        in .null?      then raise "unreachable"
        in .deflate?   then deflate.compress(src, buffer)
        in .snappy?    then compress_snappy(src, buffer)
        in .zstandard? then zstandard.compress(src, buffer)
        in .bzip2?     then bzip2.compress(src, buffer)
        in .xz?        then xz.compress(src, buffer)
        end
        buffer.to_slice
      end

      # Returns the decompressed form of `src`, which is valid until the next call.
      def decompress(src : Bytes) : Bytes
        return src if @codec.null?
        buffer = @buffer
        buffer.clear
        buffer.limit = @max_size
        case @codec
        in .null?      then raise "unreachable"
        in .deflate?   then deflate.decompress(src, buffer)
        in .snappy?    then decompress_snappy(src, buffer)
        in .zstandard? then zstandard.decompress(src, buffer)
        in .bzip2?     then bzip2.decompress(src, buffer)
        in .xz?        then xz.decompress(src, buffer)
        end
        buffer.to_slice
      end

      private def compress_snappy(src : Bytes, dst : RawBuffer) : Nil
        table = @snappy_table ||= Slice(UInt16).new(::Snappy::HASH_SIZE, 0_u16)
        ptr = dst.reserve(::Snappy.max_compressed_length(src.size) + 4)
        written = ::Snappy.compress_into(src, ptr, table)
        IO::ByteFormat::BigEndian.encode(Digest::CRC32.checksum(src), Bytes.new(ptr + written, 4))
        dst.advance(written + 4)
      rescue ex : ::Snappy::Error
        raise CodecError.new(ex.message)
      rescue ex : OverflowError
        raise CodecError.new("An Avro block of #{src.size} bytes is too large for Snappy", cause: ex)
      end

      private def decompress_snappy(src : Bytes, dst : RawBuffer) : Nil
        raise CodecError.new("Truncated Avro Snappy block (missing 4-byte CRC32)") if src.size < 4
        payload = src[0, src.size - 4]
        size = ::Snappy.uncompressed_length(payload)
        SnappyCodec.check_expansion(size, payload.size)
        dst.advance(::Snappy.decompress_into(payload, dst.reserve(size), size)) if size > 0
        SnappyCodec.check_crc(dst.to_slice, src[payload.size, 4])
      rescue ex : ::Snappy::Error
        raise CodecError.new(ex.message)
      end

      private def deflate : DeflateCodec
        @deflate ||= DeflateCodec.new(@level || DeflateCodec::DEFAULT_LEVEL)
      end

      private def zstandard : ZstandardCodec
        @zstandard ||= ZstandardCodec.new(@level || ZstandardCodec::DEFAULT_LEVEL)
      end

      private def bzip2 : Bzip2Codec
        @bzip2 ||= Bzip2Codec.new
      end

      private def xz : XzCodec
        @xz ||= XzCodec.new
      end
    end
  end
end
