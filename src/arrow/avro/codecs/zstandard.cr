require "zstd"
require "./raw_buffer"

module Arrow
  module Avro
    # :nodoc:
    # Zstandard frames, which unlike those of `Zstd.decompress` are bounded by the
    # limit of the output buffer.
    class ZstandardCodec
      DEFAULT_LEVEL = 3

      @dctx : LibZstd::DCtx = Pointer(Void).null

      def initialize(@level : Int32 = DEFAULT_LEVEL)
      end

      # Appends the compressed form of `src` to `dst`.
      def compress(src : Bytes, dst : RawBuffer) : Nil
        bound = ::Zstd.compress_bound(src.size)
        dst.advance(::Zstd.compress_into(src, Bytes.new(dst.reserve(bound), bound), @level))
      rescue ex : ::Zstd::Error
        raise CodecError.new(ex.message)
      end

      # Appends the decompressed form of `src` to `dst`, up to its limit.
      def decompress(src : Bytes, dst : RawBuffer) : Nil
        raise CodecError.new("Empty Avro zstandard block") if src.empty?
        size = ::Zstd.decompressed_size(src)
        return if size && size <= dst.room && decompress_frame(src, dst, size.to_i32)
        decompress_stream(src, dst)
      rescue ex : ::Zstd::Error
        raise CodecError.new("Corrupt Avro zstandard block: #{ex.message}")
      end

      def finalize
        LibZstd.free_dctx(@dctx) unless @dctx.null?
      end

      # Decompresses `src` if it is a single frame of `size` bytes.
      private def decompress_frame(src : Bytes, dst : RawBuffer, size : Int32) : Bool
        dst.advance(::Zstd.decompress_into(src, Bytes.new(dst.reserve(size), size)))
        true
      rescue ::Zstd::Error
        false
      end

      private def decompress_stream(src : Bytes, dst : RawBuffer) : Nil
        @dctx = LibZstd.create_dctx if @dctx.null?
        input = LibZstd::InBuffer.new(src: src.to_unsafe.as(Void*), size: LibC::SizeT.new(src.size), pos: LibC::SizeT.new(0))
        step = Math.max(src.size.to_i64 * 4, 4096_i64)
        loop do
          room = Math.min(step, dst.room.to_i64).to_i32
          output = LibZstd::OutBuffer.new(dst: dst.reserve(room).as(Void*), size: LibC::SizeT.new(room), pos: LibC::SizeT.new(0))
          status = LibZstd.decompress_stream(@dctx, pointerof(output), pointerof(input))
          unless LibZstd.is_error(status) == 0
            raise CodecError.new("Corrupt Avro zstandard block: #{String.new(LibZstd.get_error_name(status))}")
          end
          dst.advance(output.pos.to_i32)
          return if status == 0 && input.pos == input.size
          if output.pos < output.size
            raise CodecError.new("Truncated Avro zstandard block") if input.pos == input.size
          else
            dst.reserve(1) if dst.room == 0
          end
          step *= 2
        end
      rescue ex
        # The context may be in the middle of a frame.
        LibZstd.free_dctx(@dctx)
        @dctx = Pointer(Void).null
        raise ex
      ensure
        Arrow.keep_alive(self)
      end
    end
  end
end
