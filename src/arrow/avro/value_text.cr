require "./codec"

module Arrow
  module Avro
    # :nodoc:
    # Text of values that have no Arrow type of their own.
    module ValueText
      extend self

      # Text that must not take more than a number of bytes.
      private class Builder < ::String::Builder
        def initialize(@limit : Int64)
          super()
        end

        def write(slice : Bytes) : Nil
          check(slice.size)
          super
        end

        def write_byte(byte : UInt8) : Nil
          check(1)
          super
        end

        private def check(size : Int32) : Nil
          ValueText.too_long(@limit) if bytesize + size.to_i64 > @limit
        end
      end

      # Returns containers as JSON, and other values as their plain text.
      #
      # Raises `CodecError` if containers take more than `limit` bytes.
      def render(value : Value, limit : Int64) : ::String
        case value
        when Bytes then latin1(value)
        when ::Array(Value), Hash(::String, Value)
          too_long(limit) if least_size(value) > limit
          io = Builder.new(limit)
          json = JSON::Builder.new(io)
          json.max_nesting = BinaryDecoder::MAX_DEPTH + 1
          json.document { write_json(json, value) }
          io.to_s
        else
          value.to_s
        end
      end

      protected def too_long(limit : Int64) : NoReturn
        raise CodecError.new("Avro values expand to more than #{limit} bytes of text")
      end

      # Returns the bytes of the strings in `value`, which its text cannot be shorter than.
      # The same symbol or field name may be in it many times.
      private def least_size(value : Value) : Int64
        case value
        when ::String       then value.bytesize.to_i64
        when Bytes          then value.size.to_i64
        when ::Array(Value) then value.sum(0_i64) { |item| least_size(item) }
        when Hash(::String, Value)
          size = 0_i64
          value.each { |key, item| size += key.bytesize + least_size(item) }
          size
        when UnionValue then least_size(value.value)
        else                 0_i64
        end
      end

      private def write_json(json : JSON::Builder, value : Value) : Nil
        case value
        in Nil              then json.null
        in Bool             then json.bool(value)
        in Int32, Int64     then json.number(value)
        in Float32, Float64 then value.finite? ? json.number(value) : json.string(value.to_s)
        in ::String         then json.string(value)
        in Bytes            then json.string(latin1(value))
        in ::Array(Value)
          json.array { value.each { |item| write_json(json, item) } }
        in Hash(::String, Value)
          json.object { value.each { |key, item| json.field(key) { write_json(json, item) } } }
        in UnionValue
          write_json(json, value.value)
        end
      end

      # The Avro JSON encoding maps each byte to the code point of the same value.
      private def latin1(bytes : Bytes) : ::String
        ::String.build(bytes.size) { |io| bytes.each { |byte| io << byte.unsafe_chr } }
      end
    end
  end
end
