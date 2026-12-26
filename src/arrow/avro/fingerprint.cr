require "json"
require "./schema"

module Arrow
  module Avro
    class Schema
      # Returns the Parsing Canonical Form of this schema: its JSON text without
      # whitespace and without attributes that do not affect how data is decoded.
      #
      # ```
      # Arrow::Avro::Schema.timestamp_micros.canonical_form # => "\"long\""
      # ```
      def canonical_form : ::String
        ::String.build do |io|
          json = JSON::Builder.new(io)
          json.max_nesting = MAX_JSON_NESTING
          json.document { write_canonical(json, Set(::String).new) }
        end
      rescue ex : JSON::Error
        raise SchemaError.new("Cannot serialize Avro schema: #{ex.message}")
      end

      # Returns the 64-bit Rabin fingerprint (CRC-64-AVRO) of `#canonical_form`,
      # which identifies the schema of a `SingleObject` message.
      #
      # ```
      # Arrow::Avro::Schema.int.fingerprint # => 0x7275d51a3f395c8f
      # ```
      def fingerprint : UInt64
        Rabin.fingerprint(canonical_form.to_slice)
      end

      protected def write_canonical(json : JSON::Builder, seen : Set(::String)) : Nil
        if fn = fullname
          return json.string(fn) unless seen.add?(fn)
        elsif @kind.primitive?
          return json.string(@kind.avro_name)
        elsif @kind.union?
          return json.array { @branches.each(&.write_canonical(json, seen)) }
        end

        json.object do
          json.field "name", fullname if @name
          json.field "type", @kind.avro_name
          case @kind
          when .record?
            json.field("fields") do
              json.array { @fields.each { |field| write_canonical_field(json, field, seen) } }
            end
          when .enum?  then json.field "symbols", @symbols
          when .array? then json.field("items") { @items.not_nil!.write_canonical(json, seen) }
          when .map?   then json.field("values") { @values.not_nil!.write_canonical(json, seen) }
          else              json.field "size", @fixed_size
          end
        end
      end

      private def write_canonical_field(json : JSON::Builder, field : Field, seen : Set(::String)) : Nil
        json.object do
          json.field "name", field.name
          json.field("type") { field.schema.write_canonical(json, seen) }
        end
      end
    end

    # The CRC-64-AVRO hash of the Avro specification.
    module Rabin
      # Fingerprint of an empty input, and the polynomial.
      EMPTY = 0xc15d213aa4d7a795_u64

      private TABLE = StaticArray(UInt64, 256).new do |i|
        8.times.reduce(i.to_u64) { |fp, _| (fp >> 1) ^ (EMPTY & (0_u64 &- (fp & 1))) }
      end

      # Returns the fingerprint of `bytes`.
      def self.fingerprint(bytes : Bytes) : UInt64
        bytes.reduce(EMPTY) { |fp, byte| (fp >> 8) ^ TABLE[((fp ^ byte) & 0xff).to_i32] }
      end
    end
  end
end
