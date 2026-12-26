require "./codec"

module Arrow
  module Avro
    # :nodoc:
    # The text form of UUIDs, `8-4-4-4-12` hexadecimal digits.
    module UUIDText
      SIZE = 36

      # Position in the text of each byte.
      private POSITIONS = StaticArray[0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34]
      private DIGITS    = "0123456789abcdef".to_slice

      # Writes the 16 bytes of the UUID in the `size` bytes at `source` to `target`.
      #
      # Raises `CodecError` if it is none.
      def self.parse(source : Pointer(UInt8), size : Int32, target : Pointer(UInt8)) : Nil
        invalid = size != SIZE || {8, 13, 18, 23}.any? { |i| source[i] != '-'.ord }
        POSITIONS.each_with_index do |at, i|
          break if invalid
          high = digit(source[at])
          low = digit(source[at + 1])
          invalid = high > 15 || low > 15
          target[i] = high << 4 | low & 15 unless invalid
        end
        return unless invalid
        text = ::String.new(source, Math.min(size, 64)).scrub
        raise CodecError.new("Invalid Avro UUID #{text.inspect}")
      end

      # Writes the text of the 16 bytes at `source` to the `SIZE` bytes at `target`.
      def self.write(source : Pointer(UInt8), target : Pointer(UInt8)) : Nil
        {8, 13, 18, 23}.each { |i| target[i] = '-'.ord.to_u8 }
        POSITIONS.each_with_index do |at, i|
          target[at] = DIGITS[source[i] >> 4]
          target[at + 1] = DIGITS[source[i] & 15]
        end
      end

      # Returns the value of a hexadecimal digit, or 255.
      private def self.digit(byte : UInt8) : UInt8
        case byte
        when 48..57  then byte - 48
        when 97..102 then byte - 87
        when 65..70  then byte - 55
        else              255_u8
        end
      end
    end
  end
end
