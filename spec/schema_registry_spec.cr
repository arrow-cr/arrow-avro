require "./spec_helper"
require "http/server"
require "../src/arrow-avro/schema_registry"

private MEDIA_TYPE = "application/vnd.schemaregistry.v1+json"

# A Confluent Schema Registry with the paths, error codes, and message bodies of
# the real one, that can be made to fail.
private class Registry
  getter requests = [] of String
  # Responses to give before answering: a status, or 0 to close the connection.
  getter failures = [] of Int32
  property retry_after : String? = nil
  property authorization : String? = nil
  # Response to give instead of the usual one.
  property body : String? = nil
  property hang : Time::Span? = nil

  @schemas = {} of Int32 => JSON::Any
  @subjects = Hash(String, Array(Int32)).new { |hash, key| hash[key] = [] of Int32 }
  @server : HTTP::Server
  @port : Int32

  def initialize
    @server = HTTP::Server.new { |context| handle(context) }
    @port = @server.bind_tcp("127.0.0.1", 0).port
    spawn { @server.listen }
  end

  def url : String
    "http://127.0.0.1:#{@port}"
  end

  def close : Nil
    @server.close
  end

  def add(subject : String, schema : String, references : Array({String, String, Int32}) = [] of {String, String, Int32}, type : String? = nil) : Int32
    entry = JSON.parse({
      schema: schema, schemaType: type,
      references: references.map { |name, other, version| {name: name, subject: other, version: version} },
    }.to_json)
    id = @schemas.key_for?(entry) || @schemas.size + 1
    @schemas[id] = entry
    @subjects[subject] << id unless @subjects[subject].includes?(id)
    id
  end

  private def handle(context : HTTP::Server::Context) : Nil
    request = context.request
    response = context.response
    @requests << "#{request.method} #{request.resource}"
    if span = @hang
      sleep span
    end
    if status = @failures.shift?
      if status == 0
        response.@io.close
        return
      end
      response.headers["Retry-After"] = @retry_after.not_nil! if @retry_after
      return error(response, status, status * 100 + 1, "Failing on purpose")
    end
    if (expected = @authorization) && request.headers["Authorization"]? != expected
      return error(response, 401, 40101, "Unauthorized")
    end
    response.content_type = MEDIA_TYPE
    if text = @body
      return response.print(text)
    end
    answer(request, response)
  end

  private def answer(request, response) : Nil
    case {request.method, request.path}
    when {"GET", %r{\A/schemas/ids/(\d+)\z}}
      entry = @schemas[$1.to_i]? || return error(response, 404, 40403, "Schema #{$1} not found")
      response.print(describe(entry).to_json)
    when {"GET", %r{\A/subjects/([^/]+)/versions/(latest|\d+)\z}}
      subject = URI.decode($1)
      ids = @subjects[subject]
      return error(response, 404, 40401, "Subject '#{subject}' not found.") if ids.empty?
      version = $2 == "latest" ? ids.size : $2.to_i
      id = ids[version - 1]? || return error(response, 404, 40402, "Version #{version} not found.")
      response.print(describe(@schemas[id]).merge({"subject" => JSON::Any.new(subject), "version" => JSON::Any.new(version.to_i64), "id" => JSON::Any.new(id.to_i64)}).to_json)
    when {"POST", %r{\A/subjects/([^/]+)/versions\z}}
      return error(response, 415, 415, "HTTP 415 Unsupported Media Type") unless request.headers["Content-Type"]? == MEDIA_TYPE
      schema = JSON.parse(request.body.not_nil!)["schema"].as_s
      begin
        Arrow::Avro::Schema.parse(schema)
      rescue Arrow::Avro::SchemaError
        return error(response, 422, 42201, "Invalid schema")
      end
      response.print({id: add(URI.decode($1), schema)}.to_json)
    else
      error(response, 404, 404, "HTTP 404 Not Found")
    end
  end

  # Avro is the default type, which is not mentioned.
  private def describe(entry : JSON::Any) : Hash(String, JSON::Any)
    entry.as_h.reject { |_, value| value.raw.nil? || value.as_a?.try(&.empty?) }
  end

  private def error(response, status : Int32, code : Int32, message : String) : Nil
    response.status_code = status
    response.content_type = MEDIA_TYPE
    response.print({error_code: code, message: message}.to_json)
  end
end

private def with_registry(& : Registry ->) : Nil
  registry = Registry.new
  begin
    yield registry
  ensure
    registry.close
  end
end

private def client(url : String, **options) : Arrow::Avro::HttpSchemaRegistryClient
  Arrow::Avro::HttpSchemaRegistryClient.new(url, **options, retry_delay: 1.millisecond, max_retry_delay: 20.milliseconds)
end

private USER = Arrow::Avro::Schema.record("User", [Arrow::Avro::Field.new("id", Arrow::Avro::Schema.long)])

private def expect_error(status : Int32?, code : Int32? = nil, message : Regex? = nil, file = __FILE__, line = __LINE__, & : ->) : Nil
  error = expect_raises(Arrow::Avro::SchemaRegistryError, message, file: file, line: line) { yield }
  {error.status_code, error.error_code}.should eq({status, code}), file: file, line: line
end

describe Arrow::Avro::HttpSchemaRegistryClient do
  it "registers and fetches schemas, asking once for each" do
    with_registry do |registry|
      writer = client(registry.url)
      messages = (1..3).map do |i|
        Arrow::Avro::WireCodec.encode_for_subject(writer, "a/b c-value", USER, {"id" => i.to_i64} of String => Arrow::Avro::Value)
      end
      reader = client(registry.url + "/")
      messages.map { |message| Arrow::Avro::WireCodec.decode(message, reader)[1] }.should eq([{"id" => 1}, {"id" => 2}, {"id" => 3}])
      reader.get_latest_schema("a/b c-value").should eq({1, USER})
      registry.requests.should eq(["POST /subjects/a%2Fb%20c-value/versions", "GET /schemas/ids/1", "GET /subjects/a%2Fb%20c-value/versions/latest"])
    end
  end

  it "reports the errors of the registry without retrying" do
    with_registry do |registry|
      registry.add("proto-value", %(syntax = "proto3";), type: "PROTOBUF")
      registry.add("broken-value", %({"type":"nothing"}))
      registry.requests.clear
      expect_error(404, 40403, /Schema 99 not found/) { client(registry.url).get_schema_by_id(99) }
      expect_error(404, 40401, /Subject 'none' not found/) { client(registry.url).get_latest_schema("none") }
      expect_error(nil, nil, /PROTOBUF/) { client(registry.url).get_schema_by_id(1) }
      expect_error(nil, nil, /invalid schema/) { client(registry.url).get_schema_by_id(2) }
      registry.requests.size.should eq(4)
    end
  end

  it "retries failures that may pass" do
    with_registry do |registry|
      registry.add("user-value", USER.to_json)
      {[500], [503, 429], [0], [408, 0, 502]}.each do |failures|
        registry.failures.concat(failures)
        registry.requests.clear
        client(registry.url).get_schema_by_id(1).should eq(USER)
        registry.requests.size.should eq(failures.size + 1)
      end

      registry.failures.concat([500] * 4)
      expect_error(500, 50001, /Failing on purpose/) { client(registry.url).get_schema_by_id(1) }
      registry.failures.should be_empty

      registry.failures << 503
      expect_error(503, 50301) { client(registry.url, max_retries: 0).get_schema_by_id(1) }
    end
  end

  it "waits as long as the registry asks, within the limit" do
    with_registry do |registry|
      registry.add("user-value", USER.to_json)
      registry.retry_after = "1"
      registry.failures << 429
      start = Time.instant
      client = Arrow::Avro::HttpSchemaRegistryClient.new(registry.url, retry_delay: 1.millisecond, max_retry_delay: 50.milliseconds)
      client.get_schema_by_id(1)
      (Time.instant - start).should be >= 50.milliseconds
    end
  end

  it "uses the next URL when one does not answer" do
    with_registry do |registry|
      registry.add("user-value", USER.to_json)
      closed = TCPServer.new("127.0.0.1", 0)
      dead = "http://127.0.0.1:#{closed.local_address.port}"
      closed.close
      client("#{dead}, #{registry.url}").get_schema_by_id(1).should eq(USER)
      expect_error(nil) { client(dead).get_schema_by_id(1) }
    end
  end

  it "gives up on a registry that does not respond" do
    with_registry do |registry|
      registry.hang = 200.milliseconds
      expect_error(nil) { client(registry.url, read_timeout: 10.milliseconds, max_retries: 1).get_schema_by_id(1) }
      # The registry may see a request only after the client gave up on it.
      deadline = Time.instant + 10.seconds
      while registry.requests.size < 2 && Time.instant < deadline
        sleep 1.millisecond
      end
      registry.requests.size.should eq(2)
    end
  end

  it "authenticates" do
    with_registry do |registry|
      registry.add("user-value", USER.to_json)
      registry.authorization = "Basic #{Base64.strict_encode("me:secret")}"
      expect_error(401, 40101) { client(registry.url).get_schema_by_id(1) }
      client(registry.url, username: "me", password: "secret").get_schema_by_id(1).should eq(USER)
      client(registry.url.sub("://", "://me:secret@")).get_schema_by_id(1).should eq(USER)
      registry.authorization = "Bearer token"
      client(registry.url, headers: HTTP::Headers{"Authorization" => "Bearer token"}).get_schema_by_id(1).should eq(USER)
    end
  end

  it "resolves references to other schemas" do
    with_registry do |registry|
      registry.add("street", %({"type":"record","name":"Street","namespace":"geo","fields":[{"name":"name","type":"string"}]}))
      registry.add("address", %({"type":"record","name":"Address","namespace":"geo","fields":[{"name":"street","type":"Street"}]}), [{"geo.Street", "street", 1}])
      id = registry.add("person", %({"type":"record","name":"Person","fields":[{"name":"home","type":"geo.Address"},{"name":"work","type":"geo.Street"}]}),
        [{"geo.Address", "address", 1}, {"geo.Street", "street", 1}])
      schema = client(registry.url).get_schema_by_id(id)
      schema.fields[0].schema.fields[0].schema.should be(schema.fields[1].schema)
      registry.requests.count(&.includes?("/street/")).should eq(1)

      missing = registry.add("missing", %("geo.Nothing"), [{"geo.Nothing", "nothing", 1}])
      expect_error(404, 40401) { client(registry.url).get_schema_by_id(missing) }
      # References in a circle end, and leave a type undefined.
      registry.add("circle", %({"type":"record","name":"C","fields":[{"name":"d","type":"D"}]}), [{"C", "circle", 1}])
      expect_error(nil, nil, /Unknown Avro type/) { client(registry.url).get_latest_schema("circle") }
    end
  end

  it "rejects responses that are not from a registry" do
    with_registry do |registry|
      {"<html>", "[]", "{}", %({"schema":5}), %({"schema":"\\"int"}), ""}.each do |body|
        registry.body = body
        expect_raises(Arrow::Avro::SchemaRegistryError) { client(registry.url).get_schema_by_id(1) }
        expect_raises(Arrow::Avro::SchemaRegistryError) { client(registry.url).get_latest_schema("s") }
        expect_raises(Arrow::Avro::SchemaRegistryError) { client(registry.url).register_schema("s", USER) }
      end
    end
    expect_raises(ArgumentError) { client(" , ") }
    expect_raises(Arrow::Avro::SchemaRegistryError) { client("not a url").get_schema_by_id(1) }
  end
end
