require "../schema"

module Arrow
  module Avro
    # :nodoc:
    # Growable byte buffer outside the GC heap, limited to a number of bytes.
    class RawBuffer < IO
      getter size : Int32 = 0
      # Largest size the buffer may grow to.
      property limit : Int32 = Int32::MAX

      @capacity = 0
      @ptr : Pointer(UInt8) = Pointer(UInt8).null

      def to_unsafe : Pointer(UInt8)
        @ptr
      end

      # Returns the content, which is valid until the buffer is written to again.
      def to_slice : Bytes
        Bytes.new(@ptr, @size)
      end

      def read(slice : Bytes)
        raise IO::Error.new("Not readable")
      end

      def write(slice : Bytes) : Nil
        reserve(slice.size).copy_from(slice.to_unsafe, slice.size)
        advance(slice.size)
      end

      @[AlwaysInline]
      def write_byte(byte : UInt8) : Nil
        reserve(1).value = byte
        advance(1)
      end

      def clear : Nil
        @size = 0
      end

      # Bytes that still fit within the limit.
      def room : Int32
        @limit - @size
      end

      # Makes room for `extra` bytes after `#size` and returns their address.
      @[AlwaysInline]
      def reserve(extra : Int32) : Pointer(UInt8)
        grow(extra) if extra > @capacity &- @size
        @ptr + @size
      end

      # Adds `count` bytes that were written after `#reserve`.
      @[AlwaysInline]
      def advance(count : Int32) : Nil
        @size &+= count
      end

      private def grow(extra : Int32) : Nil
        if extra > room
          raise CodecError.new("Avro block is larger than #{@limit} bytes when decompressed")
        end
        capacity = Math.min(Math.max(@size + extra, Math.min(@capacity.to_i64 * 2, Int32::MAX.to_i64).to_i32), @limit)
        ptr = LibC.realloc(@ptr.as(Void*), capacity)
        raise CodecError.new("Out of memory for an Avro block of #{capacity} bytes") if ptr.null?
        @ptr = ptr.as(Pointer(UInt8))
        @capacity = capacity
      end

      def finalize
        LibC.free(@ptr.as(Void*))
      end
    end
  end
end
