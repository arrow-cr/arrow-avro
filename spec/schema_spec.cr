require "./spec_helper"

private alias Schema = Arrow::Avro::Schema

describe Schema do
  it "keeps the namespaces of nested types" do
    text = %({"type":"record","name":"Outer","namespace":"a.b","fields":[) +
           %({"name":"x","type":{"type":"record","name":"Plain","namespace":"","fields":[{"name":"e","type":{"type":"enum","name":"E","symbols":["A"]}}]}},) +
           %({"name":"y","type":{"type":"fixed","name":"F","size":2}}]})
    schema = Schema.parse(text)
    schema.fields[0].schema.fullname.should eq("Plain")
    schema.fields[0].schema.fields[0].schema.fullname.should eq("E")
    schema.fields[1].schema.fullname.should eq("a.b.F")
    schema.to_json.should eq(text)
    Schema.parse(schema.to_json).should eq(schema)
  end

  it "keeps attributes of every kind of type" do
    {
      %({"type":"map","values":"int","logicalType":"set","note":1}),
      %({"type":"array","items":"int","logicalType":"map"}),
      %({"type":"record","name":"R","fields":[],"logicalType":"variant"}),
      %({"type":"enum","name":"E","symbols":["A"],"logicalType":"flag"}),
      %({"type":"fixed","name":"F","doc":"text","size":0}),
      %([]),
    }.each { |text| Schema.parse(text).to_json.should eq(text) }
    # Attributes around an unnamed type belong to it.
    Schema.parse(%({"type":{"type":"long"},"logicalType":"timestamp-millis"})).should eq(Schema.timestamp_millis)
    Schema.parse(%({"type":{"type":"bytes"},"logicalType":"decimal","precision":4})).should eq(Schema.decimal(4, 0))
  end

  it "compares and serializes recursive and deeply nested schemas" do
    list = %({"type":"record","name":"L","fields":[{"name":"next","type":["null","L"]}]})
    (Schema.parse(list) == Schema.parse(list)).should be_true
    (Schema.parse(list) == Schema.parse(list.sub("next", "other"))).should be_false

    deep = %("int")
    500.times { deep = %({"type":"array","items":#{deep}}) }
    Schema.parse(deep).to_json.should eq(deep)
    expect_raises(Arrow::Avro::SchemaError) { Schema.parse("[" * 5_000 + "]" * 5_000) }
  end

  # From schema-tests.txt of Apache Avro.
  it "computes canonical forms and fingerprints" do
    {
      { %({"type":"null"}), %("null"), 7195948357588979594_i64 },
      { %("boolean"), %("boolean"), -6970731678124411036_i64 },
      { %({"type":"int","logicalType":"date"}), %("int"), 8247732601305521295_i64 },
      { %({"fields":[], "type":"record", "name":"foo", "doc":"foo", "aliases":["foo","bar"]}), %({"name":"foo","type":"record","fields":[]}), -4824392279771201922_i64 },
      { %({"fields":[{"type":{"type":"boolean"}, "name":"f1"}], "type":"record", "name":"foo"}), %({"name":"foo","type":"record","fields":[{"name":"f1","type":"boolean"}]}), 7843277075252814651_i64 },
    }.each do |text, canonical, fingerprint|
      schema = Schema.parse(text)
      schema.canonical_form.should eq(canonical)
      schema.fingerprint.to_i64!.should eq(fingerprint)
    end
    nested = Schema.parse(%({"type":"record","name":"R","namespace":"n","fields":[{"name":"a","type":{"type":"fixed","size":3,"name":"F"}},{"name":"b","type":["null","F"],"default":null}]}))
    nested.canonical_form.should eq(%({"name":"n.R","type":"record","fields":[{"name":"a","type":{"name":"n.F","type":"fixed","size":3}},{"name":"b","type":["null","n.F"]}]}))
  end

  it "uses the first branch a union default matches" do
    writer = Schema.parse(%({"type":"record","name":"R","fields":[]}))
    reader = Schema.parse(%({"type":"record","name":"R","fields":[{"name":"a","type":["null","int"],"default":5},{"name":"b","type":["null","int"],"default":null}]}))
    Arrow::Avro::BinaryDecoder.decode(writer, Bytes.empty, reader_schema: reader).should eq({"a" => 5, "b" => nil})
  end

  it "converts numbers to the types of a union" do
    schema = Schema.parse(%(["null","double"]))
    Arrow::Avro::BinaryEncoder.encode(schema, 1).should eq(Arrow::Avro::BinaryEncoder.encode(schema, 1.0))
    Arrow::Avro::BinaryEncoder.encode(Schema.parse(%(["null","long"])), 7).should eq(Bytes[2, 14])
  end
end

describe Arrow::Avro::SingleObject do
  # From the interoperability tests of Apache Avro.
  message = File.read("#{__DIR__}/fixtures/single_object.bin").to_slice
  schema = Schema.parse(<<-JSON)
    {"type":"record","namespace":"org.apache.avro","name":"TestMessage","fields":[
      {"name":"id","type":"long"},{"name":"name","type":"string"},{"name":"tags","type":{"type":"array","items":"string"}}
    ]}
    JSON

  it "reads and writes messages" do
    store = Arrow::Avro::SingleObject::SchemaStore.new([schema])
    value = Arrow::Avro::SingleObject.decode(message, store)
    value.should eq({"id" => 42_i64, "name" => "Bill", "tags" => ["dog_lover", "cat_hater"]})
    Arrow::Avro::SingleObject.encode(schema, value).should eq(message)

    reader = Schema.parse(%({"type":"record","name":"TestMessage","fields":[{"name":"name","type":"string"}]}))
    Arrow::Avro::SingleObject.decode(message, store, reader).should eq({"name" => "Bill"})
  end

  it "rejects other messages" do
    store = Arrow::Avro::SingleObject::SchemaStore.new
    expect_raises(Arrow::Avro::CodecError, /Unknown Avro schema fingerprint/) { Arrow::Avro::SingleObject.decode(message, store) }
    store.add(schema)
    {Bytes.empty, message[0, 9], message[0, 15], Bytes[0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7]}.each do |bytes|
      expect_raises(Arrow::Avro::CodecError) { Arrow::Avro::SingleObject.decode(bytes, store) }
    end
  end

  it "does not write different types with the same name" do
    first = Arrow::Avro::Schema.record("x", [Arrow::Avro::Field.new("a", Arrow::Avro::Schema.int)])
    other = Arrow::Avro::Schema.record("x", [Arrow::Avro::Field.new("b", Arrow::Avro::Schema.string)])
    both = ->(second : Arrow::Avro::Schema) do
      Arrow::Avro::Schema.record("top", [Arrow::Avro::Field.new("p", first), Arrow::Avro::Field.new("q", Arrow::Avro::Schema.array(second))])
    end
    expect_raises(Arrow::Avro::SchemaError, /different types named "x"/) { both.call(other).to_json }
    expect_raises(Arrow::Avro::SchemaError, /different types named "x"/) { Arrow::Avro::OcfWriter.new(IO::Memory.new, both.call(other)) }
    same = Arrow::Avro::Schema.record("x", [Arrow::Avro::Field.new("a", Arrow::Avro::Schema.int)])
    Arrow::Avro::Schema.parse(both.call(same).to_json).should eq(both.call(first))
  end
end
