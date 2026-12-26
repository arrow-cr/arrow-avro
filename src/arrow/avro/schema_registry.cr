require "http/client"
require "json"
require "sync"
require "./codec"

module Arrow
  module Avro
    # Raised when a Confluent Schema Registry request or lookup fails.
    class SchemaRegistryError < Error
      # HTTP status of the response, or `nil` if there was none.
      getter status_code : Int32?
      # Error code of the registry, for example `40401` for an unknown subject.
      getter error_code : Int32?

      def initialize(message : ::String? = nil, cause : Exception? = nil, *, @status_code : Int32? = nil, @error_code : Int32? = nil)
        super(message, cause)
      end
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
    #
    # Schemas are cached by ID, and IDs by registered schema. References to other
    # schemas are resolved. Failed connections, timeouts, and responses 408, 429, and
    # 5xx are retried with increasing delays, on the next URL if there are several.
    # Every failure raises `SchemaRegistryError`.
    #
    # ```
    # require "arrow-avro/schema_registry"
    #
    # client = Arrow::Avro::HttpSchemaRegistryClient.new("http://localhost:8081", max_retries: 5)
    # latest_id, latest_schema = client.get_latest_schema("users-value")
    # ```
    class HttpSchemaRegistryClient
      include SchemaRegistryClient

      # Largest response that is read.
      MAX_RESPONSE_BYTES = 64 * 1024 * 1024
      # Most schemas that one schema may refer to, directly and indirectly.
      MAX_REFERENCES = 1_000

      private MEDIA_TYPE = "application/vnd.schemaregistry.v1+json"

      # Normalized base URLs of the Schema Registry service (without trailing slash).
      getter base_urls : ::Array(::String)
      # Number of times a request is repeated after a failure that may pass.
      getter max_retries : Int32

      @mutex = Sync::RWLock.new
      @cache = {} of Int32 => Schema
      @ids = {} of {::String, ::String} => Int32
      @headers : HTTP::Headers
      @current_url = Atomic(Int32).new(0)

      # Creates an HTTP client targeting `base_url` with optional extra HTTP `headers`
      # (for example, authentication headers).
      #
      # `base_url` may list several URLs of one registry, separated by commas. A user
      # and password in a URL, or `username` and `password`, are sent as basic
      # authentication. The first retry follows after `retry_delay`, and each further
      # one after twice as long as the one before, or after the time in the
      # `Retry-After` header if that is longer, but at most after `max_retry_delay`.
      def initialize(
        base_url : ::String,
        headers : HTTP::Headers? = nil,
        *,
        @username : ::String? = nil,
        @password : ::String? = nil,
        @tls : HTTP::Client::TLSContext = nil,
        @connect_timeout : Time::Span = 10.seconds,
        @read_timeout : Time::Span = 30.seconds,
        @max_retries : Int32 = 3,
        @retry_delay : Time::Span = 100.milliseconds,
        @max_retry_delay : Time::Span = 5.seconds,
      )
        @base_urls = base_url.split(',').map(&.strip.rstrip('/')).reject(&.empty?)
        raise ArgumentError.new("Schema Registry URL is empty") if @base_urls.empty?
        raise ArgumentError.new("max_retries must not be negative") if @max_retries < 0
        @headers = headers ? headers.dup : HTTP::Headers.new
        @headers["Accept"] ||= "#{MEDIA_TYPE}, application/json"
      end

      # Normalized base URL of the Schema Registry service (without trailing slash),
      # the first if there are several.
      def base_url : ::String
        @base_urls.first
      end

      # Fetches the `Schema` for global `id` via `GET /schemas/ids/{id}`,
      # returning a cached instance when previously loaded.
      def get_schema_by_id(id : Int32) : Schema
        if cached = @mutex.read { @cache[id]? }
          return cached
        end
        schema = parse_schema(request("GET", "/schemas/ids/#{id}"))
        @mutex.write { @cache[id] = schema }
        schema
      end

      # Registers `schema` under `subject` via `POST /subjects/{subject}/versions`,
      # caches the mapping locally, and returns the assigned schema ID.
      def register_schema(subject : ::String, schema : Schema) : Int32
        json = schema.to_json
        if id = @mutex.read { @ids[{subject, json}]? }
          return id
        end
        response = request("POST", "/subjects/#{URI.encode_path_segment(subject)}/versions", {schema: json}.to_json)
        id = read_id(response)
        @mutex.write do
          @cache[id] ||= schema
          @ids[{subject, json}] = id
        end
        id
      end

      # Fetches the latest `{schema_id, schema}` under `subject` via
      # `GET /subjects/{subject}/versions/latest` and caches it locally.
      def get_latest_schema(subject : ::String) : {Int32, Schema}
        response = request("GET", "/subjects/#{URI.encode_path_segment(subject)}/versions/latest")
        id = read_id(response)
        if cached = @mutex.read { @cache[id]? }
          return {id, cached}
        end
        schema = parse_schema(response)
        @mutex.write { @cache[id] = schema }
        {id, schema}
      end

      private def read_id(response : Hash(::String, JSON::Any)) : Int32
        response["id"]?.try(&.as_i?) || raise SchemaRegistryError.new("Registry response missing \"id\" field")
      end

      private def parse_schema(response : Hash(::String, JSON::Any)) : Schema
        named = {} of ::String => Schema
        add_references(response, named, Set({::String, Int32}).new)
        parse_schema(response, named)
      end

      private def parse_schema(response : Hash(::String, JSON::Any), named : Hash(::String, Schema)) : Schema
        type = response["schemaType"]?.try(&.as_s?) || "AVRO"
        raise SchemaRegistryError.new("Registry schema is of type #{type.inspect}, not Avro") unless type == "AVRO"
        text = response["schema"]?.try(&.as_s?) || raise SchemaRegistryError.new("Registry response missing \"schema\" field")
        Schema.parse(text, named)
      rescue ex : SchemaError
        raise SchemaRegistryError.new("Registry returned an invalid schema: #{ex.message}", ex)
      end

      # Adds the types that `response` refers to, which may refer to others in turn.
      private def add_references(response : Hash(::String, JSON::Any), named : Hash(::String, Schema), seen : Set({::String, Int32})) : Nil
        references = response["references"]?.try(&.as_a?) || return
        references.each do |reference|
          subject = reference.as_h?.try(&.["subject"]?).try(&.as_s?)
          version = reference.as_h?.try(&.["version"]?).try(&.as_i?)
          raise SchemaRegistryError.new("Registry returned an invalid schema reference") unless subject && version
          next unless seen.add?({subject, version})
          raise SchemaRegistryError.new("Registry schema has more than #{MAX_REFERENCES} references") if seen.size > MAX_REFERENCES
          referred = request("GET", "/subjects/#{URI.encode_path_segment(subject)}/versions/#{version}")
          add_references(referred, named, seen)
          parse_schema(referred, named)
        end
      end

      # Sends a request, repeating it while it fails for reasons that may pass, and
      # returns the JSON object of the response.
      private def request(method : ::String, path : ::String, body : ::String? = nil) : Hash(::String, JSON::Any)
        attempt = 0
        loop do
          error, wait = try_request(method, path, body) { |response| return response }
          raise error if wait.nil? || attempt >= @max_retries
          sleep({wait, delay(attempt)}.max)
          attempt += 1
        end
      end

      # A random part keeps clients from retrying in step.
      private def delay(attempt : Int32) : Time::Span
        {@retry_delay * (1_i64 << {attempt, 30}.min), @max_retry_delay}.min * (0.5 + Random.rand * 0.5)
      end

      # Yields the response if there is one. Otherwise returns the error and, if
      # trying again may help, how long to wait at least.
      private def try_request(method : ::String, path : ::String, body : ::String?, & : Hash(::String, JSON::Any) ->) : {SchemaRegistryError, Time::Span?}
        index = @current_url.get
        base_url = @base_urls[index % @base_urls.size]
        begin
          status, retry_after, text = exchange(method, base_url, path, body)
        rescue ex : IO::Error
          @current_url.compare_and_set(index, (index + 1) % @base_urls.size)
          return {SchemaRegistryError.new("#{method} #{path} failed: #{ex.message}", ex), Time::Span.zero}
        end
        if status.success?
          object = begin
            JSON.parse(text).as_h?
          rescue ex : JSON::ParseException
            raise SchemaRegistryError.new("#{method} #{path} returned invalid JSON: #{ex.message}", ex, status_code: status.code)
          end
          yield object || raise SchemaRegistryError.new("#{method} #{path} did not return a JSON object", status_code: status.code)
        end
        error = response_error(method, path, status, text)
        return {error, nil} unless status.server_error? || status.request_timeout? || status.too_many_requests?
        @current_url.compare_and_set(index, (index + 1) % @base_urls.size) if status.server_error?
        {error, {retry_after, @max_retry_delay}.min}
      end

      private def exchange(method : ::String, base_url : ::String, path : ::String, body : ::String?) : {HTTP::Status, Time::Span, ::String}
        uri = URI.parse(base_url)
        client = HTTP::Client.new(uri, tls: @tls)
        begin
          client.connect_timeout = @connect_timeout
          client.read_timeout = @read_timeout
          client.write_timeout = @read_timeout
          if username = @username
            client.basic_auth(username, @password)
          elsif (username = uri.user) && !@headers.has_key?("Authorization")
            client.basic_auth(username, uri.password)
          end
          headers = @headers.dup
          headers["Content-Type"] = MEDIA_TYPE if body
          client.exec(method, "#{uri.path.rstrip('/')}#{path}", headers, body) do |response|
            text = ::String::Builder.new
            if io = response.body_io?
              if IO.copy(io, text, MAX_RESPONSE_BYTES + 1) > MAX_RESPONSE_BYTES
                raise SchemaRegistryError.new("#{method} #{path} returned more than #{MAX_RESPONSE_BYTES} bytes", status_code: response.status_code)
              end
            end
            retry_after = response.headers["Retry-After"]?.try(&.to_i?) || 0
            return {response.status, {retry_after, 0}.max.seconds, text.to_s}
          end
        ensure
          client.close
        end
      rescue ex : SchemaRegistryError | IO::Error
        raise ex
      rescue ex
        {% unless flag?(:without_openssl) %}
          raise IO::Error.new(ex.message, ex) if ex.is_a?(OpenSSL::Error)
        {% end %}
        raise SchemaRegistryError.new("#{method} #{path} failed: #{ex.message}", ex)
      end

      # Errors are reported as `{"error_code": 40401, "message": "Subject not found"}`.
      private def response_error(method : ::String, path : ::String, status : HTTP::Status, text : ::String) : SchemaRegistryError
        details = begin
          JSON.parse(text).as_h?
        rescue JSON::ParseException
          nil
        end
        code = details.try(&.["error_code"]?).try(&.as_i?)
        message = details.try(&.["message"]?).try(&.as_s?) || text[0, 500]
        SchemaRegistryError.new("#{method} #{path} failed with HTTP #{status.code}#{" (error #{code})" if code}: #{message}",
          status_code: status.code, error_code: code)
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
