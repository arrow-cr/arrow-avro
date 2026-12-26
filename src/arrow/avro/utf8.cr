module Arrow
  module Avro
    # :nodoc:
    module UTF8
      HIGH_BITS = 0x8080808080808080_u64

      # Returns `true` if the `size` bytes at `ptr` are valid UTF-8.
      @[AlwaysInline]
      def self.valid?(ptr : Pointer(UInt8), size : Int32) : Bool
        ascii?(ptr, size) || Unicode.valid?(Bytes.new(ptr, size, read_only: true))
      end

      # Words at the end overlap those before, so that no byte is read on its own.
      @[AlwaysInline]
      private def self.ascii?(ptr : Pointer(UInt8), size : Int32) : Bool
        if size >= 8
          bits = (ptr + size - 8).as(Pointer(UInt64)).value
          i = 0
          while i < size - 8
            bits |= (ptr + i).as(Pointer(UInt64)).value
            i += 8
          end
        elsif size >= 4
          bits = (ptr.as(Pointer(UInt32)).value | (ptr + size - 4).as(Pointer(UInt32)).value).to_u64
        elsif size > 0
          bits = (ptr[0] | ptr[size >> 1] | ptr[size - 1]).to_u64
        else
          return true
        end
        bits & HIGH_BITS == 0
      end
    end
  end
end
