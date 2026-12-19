require "http/client"
require "json"
require "./codec"

module Querious
  module Avro
    class SchemaRegistryError < Error
    end

    # Pluggable Confluent Schema Registry client interface.
    module SchemaRegistryClient
      abstract def get_schema_by_id(id : Int32) : Schema
      abstract def register_schema(subject : ::String, schema : Schema) : Int32
      abstract def get_latest_schema(subject : ::String) : {Int32, Schema}
    end

    # Thread-safe in-memory Schema Registry client for testing and embedded pipelines.
    class InMemorySchemaRegistryClient
      include SchemaRegistryClient

      @mutex = Mutex.new
      @next_id : Int32 = 1
      @schemas_by_id = {} of Int32 => Schema
      @json_to_id = {} of ::String => Int32
      @subjects = {} of ::String => ::Array(Int32)

      def get_schema_by_id(id : Int32) : Schema
        @mutex.synchronize do
          @schemas_by_id[id]? || raise SchemaRegistryError.new("Schema ID #{id} not found in registry")
        end
      end

      def register_schema(subject : ::String, schema : Schema) : Int32
        canonical = schema.to_json
        @mutex.synchronize do
          id = if existing = @json_to_id[canonical]?
                 existing
               else
                 new_id = @next_id
                 @next_id += 1
                 @schemas_by_id[new_id] = schema
                 @json_to_id[canonical] = new_id
                 new_id
               end
          versions = (@subjects[subject] ||= [] of Int32)
          versions << id unless versions.last? == id
          id
        end
      end

      def get_latest_schema(subject : ::String) : {Int32, Schema}
        @mutex.synchronize do
          versions = @subjects[subject]?
          if versions.nil? || versions.empty?
            raise SchemaRegistryError.new("Subject #{subject.inspect} not found in registry")
          end
          id = versions.last
          {id, @schemas_by_id[id]}
        end
      end

      def subjects : ::Array(::String)
        @mutex.synchronize { @subjects.keys.sort! }
      end
    end

    # HTTP REST Confluent Schema Registry client supporting:
    # - `GET /schemas/ids/{id}`
    # - `POST /subjects/{subject}/versions`
    # - `GET /subjects/{subject}/versions/latest`
    # with local in-memory caching by schema ID.
    class HttpSchemaRegistryClient
      include SchemaRegistryClient

      getter base_url : ::String

      @mutex = Mutex.new
      @cache = {} of Int32 => Schema
      @headers : HTTP::Headers

      def initialize(base_url : ::String, headers : HTTP::Headers? = nil)
        @base_url = base_url.rstrip('/')
        @headers = headers ? headers.dup : HTTP::Headers.new
        @headers["Accept"] ||= "application/vnd.schemaregistry.v1+json, application/json"
      end

      def get_schema_by_id(id : Int32) : Schema
        if cached = @mutex.synchronize { @cache[id]? }
          return cached
        end
        resp = HTTP::Client.get("#{@base_url}/schemas/ids/#{id}", headers: @headers)
        unless resp.success?
          raise SchemaRegistryError.new("GET /schemas/ids/#{id} failed with HTTP #{resp.status_code}: #{resp.body}")
        end
        parsed = JSON.parse(resp.body)
        schema_str = parsed["schema"]?.try(&.as_s?) ||
                     raise SchemaRegistryError.new("Registry response missing \"schema\" field")
        schema = Schema.parse(schema_str)
        @mutex.synchronize { @cache[id] = schema }
        schema
      end

      def register_schema(subject : ::String, schema : Schema) : Int32
        body = JSON.build do |json|
          json.object do
            json.field "schema", schema.to_json
          end
        end
        req_headers = @headers.dup
        req_headers["Content-Type"] = "application/vnd.schemaregistry.v1+json"
        resp = HTTP::Client.post("#{@base_url}/subjects/#{URI.encode_path_segment(subject)}/versions", headers: req_headers, body: body)
        unless resp.success?
          raise SchemaRegistryError.new("POST /subjects/#{subject}/versions failed with HTTP #{resp.status_code}: #{resp.body}")
        end
        parsed = JSON.parse(resp.body)
        id = parsed["id"]?.try(&.as_i?) ||
             raise SchemaRegistryError.new("Registry response missing \"id\" field")
        @mutex.synchronize { @cache[id] = schema }
        id
      end

      def get_latest_schema(subject : ::String) : {Int32, Schema}
        resp = HTTP::Client.get("#{@base_url}/subjects/#{URI.encode_path_segment(subject)}/versions/latest", headers: @headers)
        unless resp.success?
          raise SchemaRegistryError.new("GET /subjects/#{subject}/versions/latest failed with HTTP #{resp.status_code}: #{resp.body}")
        end
        parsed = JSON.parse(resp.body)
        id = parsed["id"]?.try(&.as_i?) ||
             raise SchemaRegistryError.new("Registry response missing \"id\" field")
        schema_str = parsed["schema"]?.try(&.as_s?) ||
                     raise SchemaRegistryError.new("Registry response missing \"schema\" field")
        schema = Schema.parse(schema_str)
        @mutex.synchronize { @cache[id] = schema }
        {id, schema}
      end
    end

    # Confluent Schema Registry Wire Format encoder/decoder:
    # `[magic: 0x00] [schema_id: 4-byte big-endian Int32] [avro binary payload]`
    module WireCodec
      extend self

      MAGIC_BYTE  = 0x00_u8
      HEADER_SIZE =       5

      def encode(schema_id : Int32, schema : Schema, value : Value) : Bytes
        io = IO::Memory.new(64)
        io.write_byte(MAGIC_BYTE)
        io.write_bytes(schema_id, IO::ByteFormat::BigEndian)
        BinaryEncoder.write(io, schema, value)
        io.to_slice
      end

      def encode_for_subject(
        client : SchemaRegistryClient,
        subject : ::String,
        schema : Schema,
        value : Value,
      ) : Bytes
        schema_id = client.register_schema(subject, schema)
        encode(schema_id, schema, value)
      end

      def extract_schema_id(bytes : Bytes) : Int32
        raise CodecError.new("Confluent wire payload too short (#{bytes.size} bytes, minimum #{HEADER_SIZE})") if bytes.size < HEADER_SIZE
        unless bytes[0] == MAGIC_BYTE
          raise CodecError.new("Invalid Confluent wire magic byte: expected 0x00, got 0x#{bytes[0].to_s(16)}")
        end
        IO::ByteFormat::BigEndian.decode(Int32, bytes[1, 4])
      end

      def decode(
        bytes : Bytes,
        client : SchemaRegistryClient,
        reader_schema : Schema? = nil,
      ) : {Int32, Value}
        schema_id = extract_schema_id(bytes)
        writer_schema = client.get_schema_by_id(schema_id)
        payload = bytes[HEADER_SIZE..]
        value = BinaryDecoder.decode(writer_schema, payload, reader_schema: reader_schema)
        {schema_id, value}
      end
    end
  end
end
