require "./codec"
require "./fingerprint"

module Arrow
  module Avro
    # Avro single-object encoding: one value preceded by a two-byte marker and the
    # fingerprint of the schema it was written with.
    #
    # ```
    # schema = Arrow::Avro::Schema.record("User", [
    #   Arrow::Avro::Field.new("id", Arrow::Avro::Schema.long),
    # ])
    # message = Arrow::Avro::SingleObject.encode(schema, {"id" => 1_i64.as(Arrow::Avro::Value)})
    #
    # store = Arrow::Avro::SingleObject::SchemaStore.new([schema])
    # Arrow::Avro::SingleObject.decode(message, store) # => {"id" => 1_i64}
    # ```
    module SingleObject
      extend self

      # The bytes every message begins with.
      MARKER = Bytes[0xc3, 0x01]
      # Size of the marker and the little-endian fingerprint.
      HEADER_SIZE = 10

      # Schemas by fingerprint. Not safe for use from several threads while
      # schemas are being added.
      class SchemaStore
        @schemas = {} of UInt64 => Schema

        # Creates a store holding `schemas`.
        def initialize(schemas : Enumerable(Schema) = [] of Schema)
          schemas.each { |schema| add(schema) }
        end

        # Adds `schema` and returns its fingerprint.
        def add(schema : Schema) : UInt64
          schema.fingerprint.tap { |fingerprint| @schemas[fingerprint] = schema }
        end

        # Returns the schema with `fingerprint`, or `nil`.
        def []?(fingerprint : UInt64) : Schema?
          @schemas[fingerprint]?
        end
      end

      # Encodes `value` as a message.
      def encode(schema : Schema, value : Value) : Bytes
        io = IO::Memory.new(64)
        io.write(MARKER)
        io.write_bytes(schema.fingerprint, IO::ByteFormat::LittleEndian)
        BinaryEncoder.write(io, schema, value)
        io.to_slice
      end

      # Returns `true` if `message` begins like a single-object message.
      def message?(message : Bytes) : Bool
        message.size >= HEADER_SIZE && message[0, 2] == MARKER
      end

      # Returns the fingerprint of the schema `message` was written with.
      #
      # Raises `CodecError` if `message` is not a single-object message.
      def fingerprint(message : Bytes) : UInt64
        raise CodecError.new("Not an Avro single-object message") unless message?(message)
        IO::ByteFormat::LittleEndian.decode(UInt64, message[2, 8])
      end

      # Decodes `message` with its schema from `store`, resolved to `reader_schema`
      # if given.
      #
      # Raises `CodecError` if the message is malformed or its schema is unknown.
      def decode(message : Bytes, store : SchemaStore, reader_schema : Schema? = nil) : Value
        fp = fingerprint(message)
        schema = store[fp]? || raise CodecError.new("Unknown Avro schema fingerprint 0x#{fp.to_s(16, precision: 16)}")
        BinaryDecoder.decode(schema, message[HEADER_SIZE..], reader_schema: reader_schema)
      end
    end
  end
end
