require "compress/deflate"
require "./raw_buffer"

module Arrow
  module Avro
    @[Link("z")]
    private lib LibZReset
      fun inflateReset(stream : LibZ::ZStream*) : LibZ::Error
    end

    # :nodoc:
    # Raw RFC 1951 blocks, compressed by a zlib state that is reused between blocks.
    class DeflateCodec
      # The fastest. Blocks of numbers and short strings are about 2% larger than with
      # level 6, zlib's default, which takes about three times as long.
      DEFAULT_LEVEL = 1

      @deflate = LibZ::ZStream.new
      @deflating = false
      @inflate = LibZ::ZStream.new
      @inflating = false

      def initialize(@level : Int32 = DEFAULT_LEVEL)
      end

      # Appends the compressed form of `src` to `dst`.
      def compress(src : Bytes, dst : RawBuffer) : Nil
        start_deflate
        stream = pointerof(@deflate)
        stream.value.next_in = src.to_unsafe
        stream.value.avail_in = src.size.to_u32
        step = (src.size.to_i64 + (src.size >> 10) + 64).clamp(..Int32::MAX.to_i64).to_i32
        loop do
          stream.value.next_out = dst.reserve(step)
          stream.value.avail_out = step.to_u32
          status = LibZ.deflate(stream, LibZ::Flush::FINISH)
          dst.advance((step.to_u32 - stream.value.avail_out).to_i32)
          break if status.stream_end?
          raise CodecError.new("Avro deflate failed: #{status}") unless status.ok? || status.buf_error?
        end
      end

      # Appends the decompressed form of `src` to `dst`, up to its limit.
      def decompress(src : Bytes, dst : RawBuffer) : Nil
        start_inflate
        stream = pointerof(@inflate)
        stream.value.next_in = src.to_unsafe
        stream.value.avail_in = src.size.to_u32
        # Room for an ordinary ratio, more if that turns out to be too little.
        step = Math.max(src.size.to_i64 * 4, 4096_i64)
        loop do
          room = Math.min(step, dst.room.to_i64).to_i32
          stream.value.next_out = dst.reserve(room)
          stream.value.avail_out = room.to_u32
          status = LibZ.inflate(stream, LibZ::Flush::NO_FLUSH)
          dst.advance(room - stream.value.avail_out.to_i32)
          break if status.stream_end?
          full = stream.value.avail_out == 0
          raise CodecError.new("Corrupt Avro deflate block: #{status}") unless full && (status.ok? || status.buf_error?)
          # The end marker may still follow a block of exactly the largest size.
          dst.reserve(1) if room == 0
          step *= 2
        end
      end

      def finalize
        LibZ.deflateEnd(pointerof(@deflate)) if @deflating
        LibZ.inflateEnd(pointerof(@inflate)) if @inflating
      end

      private def start_deflate : Nil
        status = if @deflating
                   LibZ.deflateReset(pointerof(@deflate))
                 else
                   LibZ.deflateInit2(pointerof(@deflate), @level, LibZ::Z_DEFLATED, -LibZ::MAX_BITS, LibZ::DEF_MEM_LEVEL,
                     Compress::Deflate::Strategy::DEFAULT.value, LibZ.zlibVersion, sizeof(LibZ::ZStream))
                 end
        raise CodecError.new("Cannot start zlib: #{status}") unless status.ok?
        @deflating = true
      end

      private def start_inflate : Nil
        status = if @inflating
                   LibZReset.inflateReset(pointerof(@inflate))
                 else
                   LibZ.inflateInit2(pointerof(@inflate), -LibZ::MAX_BITS, LibZ.zlibVersion, sizeof(LibZ::ZStream))
                 end
        raise CodecError.new("Cannot start zlib: #{status}") unless status.ok?
        @inflating = true
      end
    end
  end
end
