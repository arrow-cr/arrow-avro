require "http/client"
require "json"
require "sync"
require "./codec"

module Arrow
  module Avro
    # Raised when a Confluent Schema Registry request or lookup fails.
    class SchemaRegistryError < Error
    end

    # Pluggable Confluent Schema Registry client interface.
    #
    # Built-in implementations include `InMemorySchemaRegistryClient` for tests
    # and embedded pipelines, and `HttpSchemaRegistryClient` for remote REST
    # registries.
    module SchemaRegistryClient
      # Fetches the Avro `Schema` registered under global `id`.
      #
      # Raises `SchemaRegistryError` if the ID does not exist or the request fails.
      abstract def get_schema_by_id(id : Int32) : Schema

      # Registers `schema` under `subject` and returns its global integer schema ID.
      abstract def register_schema(subject : ::String, schema : Schema) : Int32

      # Fetches the latest `{schema_id, schema}` registered under `subject`.
      #
      # Raises `SchemaRegistryError` if `subject` has no registered versions.
      abstract def get_latest_schema(subject : ::String) : {Int32, Schema}
    end

    # Thread-safe in-memory Schema Registry client for testing and embedded pipelines.
    #
    # ```
    # require "arrow-avro/schema_registry"
    #
    # client = Arrow::Avro::InMemorySchemaRegistryClient.new
    # schema = Arrow::Avro::Schema.record("Click", [
    #   Arrow::Avro::Field.new("user_id", Arrow::Avro::Schema.int),
    #   Arrow::Avro::Field.new("url", Arrow::Avro::Schema.string),
    # ])
    # id = client.register_schema("clicks-value", schema)
    # client.get_schema_by_id(id) # => schema
    # ```
    class InMemorySchemaRegistryClient
      include SchemaRegistryClient

      @mutex = Sync::RWLock.new
      @next_id : Int32 = 1
      @schemas_by_id = {} of Int32 => Schema
      @json_to_id = {} of ::String => Int32
      @subjects = {} of ::String => ::Array(Int32)

      # Looks up a registered `Schema` by its global `id`.
      #
      # Raises `SchemaRegistryError` if `id` is not registered.
      def get_schema_by_id(id : Int32) : Schema
        @mutex.read do
          @schemas_by_id[id]? || raise SchemaRegistryError.new("Schema ID #{id} not found in registry")
        end
      end

      # Registers `schema` under `subject`, deduplicating identical canonical JSON
      # schemas, and returns the assigned global schema ID.
      def register_schema(subject : ::String, schema : Schema) : Int32
        canonical = schema.to_json
        @mutex.write do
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

      # Returns the latest `{schema_id, schema}` registered under `subject`.
      #
      # Raises `SchemaRegistryError` if `subject` is unknown.
      def get_latest_schema(subject : ::String) : {Int32, Schema}
        @mutex.read do
          versions = @subjects[subject]?
          if versions.nil? || versions.empty?
            raise SchemaRegistryError.new("Subject #{subject.inspect} not found in registry")
          end
          id = versions.last
          {id, @schemas_by_id[id]}
        end
      end

      # Returns all registered subject names in sorted order.
      def subjects : ::Array(::String)
        @mutex.read { @subjects.keys.sort! }
      end
    end

    # HTTP REST Confluent Schema Registry client supporting:
    # - `GET /schemas/ids/{id}`
    # - `POST /subjects/{subject}/versions`
    # - `GET /subjects/{subject}/versions/latest`
    # with local in-memory caching by schema ID.
    #
    # ```
    # require "arrow-avro/schema_registry"
    #
    # client = Arrow::Avro::HttpSchemaRegistryClient.new("http://localhost:8081")
    # latest_id, latest_schema = client.get_latest_schema("users-value")
    # ```
    class HttpSchemaRegistryClient
      include SchemaRegistryClient

      # Normalized base URL of the Schema Registry service (without trailing slash).
      getter base_url : ::String

      @mutex = Sync::RWLock.new
      @cache = {} of Int32 => Schema
      @headers : HTTP::Headers

      # Creates an HTTP client targeting `base_url` with optional extra HTTP `headers`
      # (for example, authentication headers).
      def initialize(base_url : ::String, headers : HTTP::Headers? = nil)
        @base_url = base_url.rstrip('/')
        @headers = headers ? headers.dup : HTTP::Headers.new
        @headers["Accept"] ||= "application/vnd.schemaregistry.v1+json, application/json"
      end

      # Fetches the `Schema` for global `id` via `GET /schemas/ids/{id}`,
      # returning a cached instance when previously loaded.
      def get_schema_by_id(id : Int32) : Schema
        if cached = @mutex.read { @cache[id]? }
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
        @mutex.write { @cache[id] = schema }
        schema
      end

      # Registers `schema` under `subject` via `POST /subjects/{subject}/versions`,
      # caches the mapping locally, and returns the assigned schema ID.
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
        @mutex.write { @cache[id] = schema }
        id
      end

      # Fetches the latest `{schema_id, schema}` under `subject` via
      # `GET /subjects/{subject}/versions/latest` and caches it locally.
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
        @mutex.write { @cache[id] = schema }
        {id, schema}
      end
    end

    # Confluent Schema Registry Wire Format encoder/decoder:
    # `[magic: 0x00] [schema_id: 4-byte big-endian Int32] [avro binary payload]`.
    #
    # Loaded opt-in via `require "arrow-avro/schema_registry"`.
    #
    # ```
    # require "arrow-avro/schema_registry"
    #
    # client = Arrow::Avro::InMemorySchemaRegistryClient.new
    # schema = Arrow::Avro::Schema.record("User", [
    #   Arrow::Avro::Field.new("id", Arrow::Avro::Schema.long),
    # ])
    # bytes = Arrow::Avro::WireCodec.encode_for_subject(
    #   client,
    #   "users-value",
    #   schema,
    #   {"id" => 1_i64.as(Arrow::Avro::Value)},
    # )
    # schema_id, value = Arrow::Avro::WireCodec.decode(bytes, client)
    # ```
    module WireCodec
      extend self

      # Leading magic byte (`0x00`) identifying the Confluent wire format.
      MAGIC_BYTE = 0x00_u8
      # Fixed byte length (`5`) of the Confluent wire header (1-byte magic + 4-byte big-endian schema ID).
      HEADER_SIZE = 5

      # Encodes `value` according to `schema` prefixed with the 5-byte Confluent
      # wire header carrying `schema_id`.
      def encode(schema_id : Int32, schema : Schema, value : Value) : Bytes
        io = IO::Memory.new(64)
        io.write_byte(MAGIC_BYTE)
        io.write_bytes(schema_id, IO::ByteFormat::BigEndian)
        BinaryEncoder.write(io, schema, value)
        io.to_slice
      end

      # Registers `schema` under `subject` using `client` and encodes `value`
      # in Confluent wire format with the returned schema ID.
      def encode_for_subject(
        client : SchemaRegistryClient,
        subject : ::String,
        schema : Schema,
        value : Value,
      ) : Bytes
        schema_id = client.register_schema(subject, schema)
        encode(schema_id, schema, value)
      end

      # Validates the Confluent wire header in `bytes` and returns the embedded
      # 32-bit big-endian schema ID without decoding the Avro payload.
      #
      # Raises `CodecError` if `bytes` is shorter than `HEADER_SIZE` or does not
      # begin with `MAGIC_BYTE`.
      def extract_schema_id(bytes : Bytes) : Int32
        raise CodecError.new("Confluent wire payload too short (#{bytes.size} bytes, minimum #{HEADER_SIZE})") if bytes.size < HEADER_SIZE
        unless bytes[0] == MAGIC_BYTE
          raise CodecError.new("Invalid Confluent wire magic byte: expected 0x00, got 0x#{bytes[0].to_s(16)}")
        end
        IO::ByteFormat::BigEndian.decode(Int32, bytes[1, 4])
      end

      # Decodes a Confluent wire-formatted `bytes` message by resolving the
      # writer schema from `client`, optionally evolving it into `reader_schema`,
      # and returning `{schema_id, value}`.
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
