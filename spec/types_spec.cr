require "./spec_helper"

private alias AS = Arrow::Avro::Schema
private alias AF = Arrow::Avro::Field
private alias DT = Arrow::DataType
private alias Unit = Arrow::TimeUnit

# Writes one column and returns the file.
private def write(column : Arrow::ColumnArray, field : Arrow::Field = Arrow::Field.new("v", column.data_type), avro : AS? = nil) : Bytes
  schema = Arrow::Schema.new([field])
  batch = Arrow::RecordBatch.new(schema, [column] of Arrow::ColumnArray)
  io = IO::Memory.new
  begin
    avro_schema = avro && AS.record("R", [AF.new("v", avro)])
    writer = Arrow::Avro::AvroWriter.new(io, schema, avro_schema: avro_schema, codec: Arrow::Avro::OcfCodec::Null)
    writer.write_batch(batch)
    writer.close
  ensure
    batch.release
  end
  io.to_slice
end

private def write_rows(type : AS, values : Array(Arrow::Avro::Value)) : Bytes
  io = IO::Memory.new
  Arrow::Avro::OcfWriter.open(io, AS.record("R", [AF.new("v", type)])) do |writer|
    values.each { |value| writer.append({"v" => value} of String => Arrow::Avro::Value) }
  end
  io.to_slice
end

# Yields the only column of a file, which is valid and leaves no memory behind.
private def read(bytes : Bytes, batch_size : Int32 = 1000, **options, & : Arrow::ColumnArray, Arrow::Field ->) : Nil
  pool = Arrow::MemoryPool.new
  reader = Arrow::Avro::AvroBatchReader.new(IO::Memory.new(bytes), **options, pool: pool, batch_size: batch_size)
  reader.each_batch do |batch|
    batch.validate!(values: true)
    yield batch[0], batch.schema[0]
  ensure
    batch.release
  end
  pool.live_allocations.should eq(0)
end

private def values(bytes : Bytes)
  Arrow::Avro::OcfReader.new(IO::Memory.new(bytes)).read_all.map(&.as(Hash)["v"])
end

private def avro_type(bytes : Bytes) : AS
  Arrow::Avro::OcfReader.new(IO::Memory.new(bytes)).schema.fields[0].schema
end

private def int32(*values, type : DT = DT.int32) : Arrow::Int32Array
  Arrow::Int32Array.from_nullable(values.to_a.map(&.as(Int32?)), data_type: type)
end

private def int64(*values, type : DT = DT.int64) : Arrow::Int64Array
  Arrow::Int64Array.from_nullable(values.to_a.map(&.try(&.to_i64).as(Int64?)), data_type: type)
end

private def plain(column : Arrow::ColumnArray) : Array(Int64?)
  values = column.is_a?(Arrow::Int32Array) ? column.to_a : column.as(Arrow::Int64Array).to_a
  values.map { |value| value.try(&.to_i64) }
end

private def text(*values) : Arrow::Utf8ViewArray
  Arrow::Utf8ViewArray.from_nullable(values.to_a.map(&.as(String?)))
end

private def buffer(*values : Int32) : Arrow::AlignedBuffer
  Arrow::AlignedBuffer.from_bytes(Slice.new(values.size) { |i| values[i] }.to_unsafe_bytes)
end

private def ids(*values : Int32) : Arrow::AlignedBuffer
  Arrow::AlignedBuffer.from_bytes(Bytes.new(values.size) { |i| values[i].to_u8 })
end

# Values of a union, each with its type id.
private def members(column : Arrow::ColumnArray) : Array({Int8, String})
  union = column.as(Arrow::UnionArray)
  (0...union.length).map do |i|
    child, row = union.locate(i)
    text = case child
           when Arrow::Int32Array, Arrow::Int64Array, Arrow::Utf8ViewArray, Arrow::BooleanArray then child[row].inspect
           when Arrow::StructArray                                                              then child.field_names.map_with_index { |name, j| "#{name}=#{child.child(j).as(Arrow::Int32Array)[row].inspect}" }.join(",")
           else                                                                                      child.null?(row) ? "nil" : child.class.to_s
           end
    {union.type_id(i), text}
  end
end

describe "Avro times" do
  it "reads and writes times of day in every unit" do
    {
      {int32(1, nil, 86_399, type: DT.time32(Unit::Second)), DT.time32(Unit::Millisecond), "time-millis", 1000},
      {int32(1, nil, 86_399_999, type: DT.time32(Unit::Millisecond)), DT.time32(Unit::Millisecond), "time-millis", 1},
      {int64(1, nil, 86_399_999_999, type: DT.time64(Unit::Microsecond)), DT.time64(Unit::Microsecond), "time-micros", 1},
      {int64(1, nil, 86_399_999_999_999, type: DT.time64(Unit::Nanosecond)), DT.time64(Unit::Nanosecond), "arrow.time-nanos", 1},
    }.each do |column, type, logical_type, factor|
      expected = plain(column).map { |value| value && value * factor }
      bytes = write(column)
      avro_type(bytes).non_null_branch.not_nil!.logical_type.should eq(logical_type)
      read(bytes) do |result, field|
        field.data_type.should eq(type)
        plain(result).should eq(expected)
      end
    end
  end

  it "still writes marked integers as times" do
    { {int32(5), "time-millis"}, {int64(5), "time-micros"} }.each do |column, name|
      bytes = write(column, Arrow::Field.new("v", column.data_type, nullable: false, metadata: {"avro.logicalType" => name}))
      avro_type(bytes).logical_type.should eq(name)
    end
  end

  it "writes dates in milliseconds as days" do
    bytes = write(int64(-86_400_000, nil, 172_800_000, type: DT.date64))
    values(bytes).should eq([-1, nil, 2])
    read(bytes) { |_, field| field.data_type.should eq(DT.date32) }
    expect_raises(Arrow::Avro::CodecError, "whole day") { write(int64(1, type: DT.date64)) }
  end

  it "does not confuse times of different kinds" do
    time = int32(1, type: DT.time32(Unit::Millisecond))
    expect_raises(Arrow::Avro::CodecError) { write(time, avro: AS.timestamp_millis) }
    expect_raises(Arrow::Avro::CodecError) { write(int64(1, type: DT.timestamp(Unit::Microsecond)), avro: AS.time_micros) }
    expect_raises(Arrow::Avro::CodecError) { write(int32(Int32::MAX, type: DT.time32(Unit::Second))) }
  end
end

describe "Avro fixed values" do
  it "reads and writes them as binary values of fixed size" do
    items = [Bytes[1, 2, 3], nil, Bytes[4, 5, 6]]
    bytes = write(Arrow::FixedSizeBinaryArray.from_nullable(items, 3))
    values(bytes).should eq(items)
    read(bytes) do |column, field|
      field.data_type.should eq(DT.fixed_size_binary(3))
      column.as(Arrow::FixedSizeBinaryArray).to_a.should eq(items)
    end
    column = Arrow::FixedSizeBinaryArray.from_nullable(items, 3)
    expect_raises(Arrow::Avro::SchemaError, "3 bytes") { write(column, avro: AS.nullable(AS.fixed("F", 4))) }
  end

  it "reads values without bytes" do
    read(write_rows(AS.nullable(AS.fixed("F", 0)), [Bytes.empty, nil] of Arrow::Avro::Value)) do |column, _|
      column.as(Arrow::FixedSizeBinaryArray).to_a.should eq([Bytes.empty, nil])
    end
  end

  it "reads UUIDs in either form, and writes them back" do
    id = "f81d4fae-7dec-11d0-a765-00a0c91e6bf6"
    raw = id.delete('-').hexbytes
    { {AS.uuid, id}, {AS.uuid, id.upcase}, {AS.fixed("Id", 16, logical_type: "uuid"), raw} }.each do |type, value|
      read(write_rows(AS.nullable(type), [value, nil] of Arrow::Avro::Value)) do |column, field|
        field.metadata.should eq({"avro.logicalType" => "uuid", "ARROW:extension:name" => "arrow.uuid"})
        column.as(Arrow::FixedSizeBinaryArray).to_a.should eq([raw, nil])
        copy = write(column.retain, field)
        avro_type(copy).non_null_branch.not_nil!.logical_type.should eq("uuid")
        values(copy).should eq([raw, nil])
        values(write(column.retain, field, AS.nullable(AS.uuid))).should eq([id, nil])
      end
    end
    read(write_rows(AS.uuid, [id] of Arrow::Avro::Value), uuids_as_text: true) { |column, _| column.as(Arrow::Utf8ViewArray)[0].should eq(id) }
  end

  it "rejects text that is no UUID" do
    ["", "x", "f81d4fae-7dec-11d0-a765-00a0c91e6bf", "g81d4fae-7dec-11d0-a765-00a0c91e6bf6", "f81d4fae07dec-11d0-a765-00a0c91e6bf6", "f81d4fae-7dec-11d0-a765-00a0c91e6b-6"].each do |text|
      expect_raises(Arrow::Avro::CodecError, "UUID") { read(write_rows(AS.uuid, [text] of Arrow::Avro::Value)) { } }
    end
  end

  it "does not allocate much for null rows of large types" do
    type = AS.nullable(AS.fixed("F", 60_000))
    pool = Arrow::MemoryPool.new(limit_bytes: 600_i64 * 1024 * 1024)
    reader = Arrow::Avro::AvroBatchReader.new(IO::Memory.new(write_rows(type, ::Array(Arrow::Avro::Value).new(20_000, nil))), pool: pool)
    rows = 0
    reader.each_batch { |batch| rows += batch.row_count; batch.release }
    rows.should eq(20_000)

    huge = write_rows(AS.nullable(AS.fixed("F", 1 << 30)), [nil] of Arrow::Avro::Value)
    read(huge) { |column, field| {column.null_count, field.data_type}.should eq({1, DT.binary_view}) }
    fields = (0...20_000).map { |i| AF.new("f#{i}", AS.fixed("F#{i}", 60_000)) }
    io = IO::Memory.new
    Arrow::Avro::OcfWriter.new(io, AS.record("R", fields)).close
    expect_raises(Arrow::Avro::SchemaError, "bytes") { Arrow::Avro::AvroBatchReader.new(io.rewind) }
  end
end

describe "Avro decimals" do
  it "reads and writes up to 76 digits" do
    largest = Arrow::Int256.pow10(76) - Arrow::Int256.new(1)
    numbers = [largest, -largest, nil, Arrow::Int256.new(-1), Arrow::Int256.new(0), Arrow::Int256.new(255), Arrow::Int256.pow10(40), Arrow::Int256.new(0_i128, UInt128::MAX), Arrow::Int256.new(-1_i128, 0_u128)]
    type = DT.decimal256(76, 5)
    {nil, AS.nullable(AS.decimal(76, 5, "D", 32)), AS.nullable(AS.decimal(76, 5, "D", 40))}.each do |avro|
      bytes = write(Arrow::Int256Array.from_nullable(numbers, data_type: type), avro: avro)
      read(bytes) do |column, field|
        field.data_type.should eq(type)
        column.as(Arrow::Int256Array).to_a.should eq(numbers)
      end
    end
    expect_raises(Arrow::Avro::CodecError, "fit") { write(Arrow::Int256Array.from_values([largest], data_type: type), avro: AS.decimal(76, 5, "D", 31)) }
  end

  it "writes the shortest encoding" do
    {0 => "00", 127 => "7f", 128 => "0080", -128 => "80", -129 => "ff7f"}.each do |number, hex|
      column = Arrow::Int256Array.from_values([Arrow::Int256.new(number)], data_type: DT.decimal256(40, 0))
      values(write(column)).should eq([hex.hexbytes])
    end
    {128 => 17, 200 => 26, 255 => 32}.each do |bit, size|
      value = Arrow::Int256.new(1)
      (bit - 1).times { value &+= value }
      Arrow::Avro::LogicalTypes.decimal_size(value).should eq(size)
      Arrow::Avro::LogicalTypes.decimal_size(-value).should eq((bit + 7) // 8)
    end
  end

  it "rejects encodings beyond 256 bits" do
    type = AS.decimal(50, 0)
    read(write_rows(type, [Bytes.new(40, 0xff_u8)] of Arrow::Avro::Value)) { |column, _| column.as(Arrow::Int256Array)[0].should eq(Arrow::Int256.new(-1)) }
    expect_raises(Arrow::Avro::CodecError, "Int256") { read(write_rows(type, [Bytes.new(40) { |i| i == 0 ? 1_u8 : 0_u8 }] of Arrow::Avro::Value)) { } }
  end

  it "writes narrow decimals with their scale" do
    {int32(12_345, nil, -1, type: DT.decimal32(9, 2)), int64(12_345, nil, -1, type: DT.decimal64(9, 2))}.each do |column|
      read(write(column)) do |result, field|
        field.data_type.should eq(DT.decimal128(9, 2))
        result.as(Arrow::Decimal128Array).raw_value(0).should eq(12_345_i128)
        result.as(Arrow::Decimal128Array).raw_value(2).should eq(-1_i128)
      end
    end
  end

  it "writes decimals with more decimal places than digits with as many digits" do
    read(write(int64(12_345, nil, -1, type: DT.decimal64(5, 9)))) do |result, field|
      field.data_type.should eq(DT.decimal128(9, 9))
      result.as(Arrow::Decimal128Array).to_a.should eq([12_345_i128, nil, -1_i128])
    end
    expect_raises(Arrow::Avro::SchemaError, "scale") { write(int64(1, type: DT.decimal64(5, -2))) }
  end

  it "never writes decimals as plain numbers, or with other scales or too many digits" do
    decimal = -> { int32(12_345, type: DT.decimal32(9, 2)) }
    expect_raises(Arrow::Avro::CodecError) { write(decimal.call, avro: AS.int) }
    expect_raises(Arrow::Avro::CodecError) { write(decimal.call, avro: AS.long) }
    expect_raises(Arrow::Avro::SchemaError, "scale") { write(decimal.call, avro: AS.decimal(9, 1)) }
    expect_raises(Arrow::Avro::CodecError, "digits") { write(decimal.call, avro: AS.decimal(4, 2)) }
    values(write(decimal.call, avro: AS.decimal(5, 2))).should eq([Bytes[0x30, 0x39]])
  end
end

describe "Avro unions in columns" do
  it "reads unions of several types as Arrow unions" do
    type = AS.union([AS.int, AS.null, AS.string, AS.record("P", [AF.new("x", AS.int)]), AS.enum("E", ["A", "B"])])
    rows = [1, "1", nil, Arrow::Avro::UnionValue.new(3, ({"x" => 7} of String => Arrow::Avro::Value).as(Arrow::Avro::Value)), Arrow::Avro::UnionValue.new(4, "B"), 2] of Arrow::Avro::Value
    {1, 4, 1000}.each do |batch_size|
      found = [] of {Int8, String}
      read(write_rows(type, rows), batch_size) do |column, field|
        field.nullable?.should be_true
        field.data_type.union_mode.should eq(Arrow::UnionMode::Dense)
        field.data_type.child_fields.not_nil!.map { |child| {child.name, child.nullable?} }.should eq([
          {"int", false}, {"null", true}, {"string", false}, {"P", false}, {"E", false},
        ])
        found.concat(members(column))
      end
      found.should eq([{0, "1"}, {2, %("1")}, {1, "nil"}, {3, "x=7"}, {4, %("B")}, {0, "2"}])
    end
  end

  it "reads unions as text on request" do
    bytes = write_rows(AS.union([AS.null, AS.int, AS.string]), [1, "x", nil] of Arrow::Avro::Value)
    read(bytes, unions_as_json: true) { |column, _| column.as(Arrow::Utf8ViewArray).to_a.should eq(["1", "x", nil]) }
    read(bytes, nested_as_json: true) { |column, _| column.as(Arrow::Utf8ViewArray).to_a.should eq(["1", "x", nil]) }
    format = Arrow::Avro::Format.new(codec: Arrow::Avro::OcfCodec::Null, unions_as_json: true)
    format.read_metadata(IO::Memory.new(bytes)).schema[0].data_type.should eq(DT.utf8_view)
    format.read_all(IO::Memory.new(bytes), Arrow::File::ReadOptions.new).each do |batch|
      batch.schema[0].data_type.should eq(DT.utf8_view)
      batch.release
    end
  end

  it "gives unions within null records a value" do
    [[AS.int, AS.string], [AS.int, AS.string, AS.null]].each do |branches|
      type = AS.nullable(AS.record("P", [AF.new("u", AS.union(branches))]))
      rows = [{"u" => 1} of String => Arrow::Avro::Value, nil, {"u" => "x"} of String => Arrow::Avro::Value, nil] of Arrow::Avro::Value
      read(write_rows(type, rows)) do |column, _|
        column.null_count.should eq(2)
        members(column.as(Arrow::StructArray).child(0)).values_at(0, 2).should eq({ {0, "1"}, {1, %("x")} })
      end
    end
  end

  it "does not repeat a wide value for null records around unions" do
    type = AS.nullable(AS.record("P", [AF.new("u", AS.union([AS.fixed("F", 60_000), AS.int]))]))
    bytes = write_rows(type, ::Array(Arrow::Avro::Value).new(20_000, nil))
    pool = Arrow::MemoryPool.new(limit_bytes: 64_i64 * 1024 * 1024)
    nulls = 0
    Arrow::Avro::AvroBatchReader.new(IO::Memory.new(bytes), pool: pool).each_batch do |batch|
      batch.validate!
      nulls += batch[0].null_count
      batch.release
    end
    nulls.should eq(20_000)
    pool.live_allocations.should eq(0)
  end

  it "reads unions within lists and other unions' records" do
    inner = AS.union([AS.long, AS.string])
    type = AS.array(AS.union([AS.null, AS.record("P", [AF.new("u", inner)]), AS.array(inner)]))
    record = {"u" => "a"} of String => Arrow::Avro::Value
    rows = [[record, nil, [1_i64, "b"] of Arrow::Avro::Value] of Arrow::Avro::Value, [] of Arrow::Avro::Value, [record] of Arrow::Avro::Value] of Arrow::Avro::Value
    read(write_rows(type, rows)) do |column, _|
      list = column.as(Arrow::ListArray)
      (0..2).map { |i| list.value_range(i) }.should eq([{0, 3}, {3, 3}, {3, 4}])
      union = list.values.as(Arrow::UnionArray)
      (0..3).map { |i| union.type_id(i) }.should eq([1, 0, 2, 1])
      members(union.children[1].as(Arrow::StructArray).child(0)).should eq([{1, %("a")}, {1, %("a")}])
      members(union.children[2].as(Arrow::ListArray).values).should eq([{0, "1"}, {1, %("b")}])
    end
  end

  it "skips unions that are not projected" do
    schema = AS.record("R", [AF.new("u", AS.union([AS.string, AS.array(AS.int), AS.null])), AF.new("v", AS.int)])
    io = IO::Memory.new
    Arrow::Avro::OcfWriter.open(io, schema) do |writer|
      ["abc", [1, 2] of Arrow::Avro::Value, nil].each_with_index { |value, i| writer.append({"u" => value, "v" => i} of String => Arrow::Avro::Value) }
    end
    reader = Arrow::Avro::AvroBatchReader.new(io.rewind, projection: [1])
    reader.each_batch { |batch| batch[0].as(Arrow::Int32Array).to_a.should eq([0, 1, 2]); batch.release }
  end

  it "writes dense and sparse unions, and reads them back" do
    fields = [Arrow::Field.new("n", DT.int32), Arrow::Field.new("s", DT.utf8_view)]
    dense = Arrow::UnionArray.new(ids(5, 2, 2, 5), [int32(1, nil), text("a", nil)] of Arrow::ColumnArray, 4, DT.union(fields, :dense, [5_i8, 2_i8]), buffer(0, 0, 1, 1))
    sparse = Arrow::UnionArray.new(ids(0, 1, 1, 0), [int32(1, 0, 0, nil), text("", "a", nil, "")] of Arrow::ColumnArray, 4, DT.union(fields, :sparse))
    sliced = Arrow::UnionArray.new(ids(9, 0, 1, 1, 0), [int32(1, nil), text("a", nil)] of Arrow::ColumnArray, 5, DT.union(fields, :dense), buffer(0, 0, 0, 1, 1))
    part = sliced.slice(1, 4)
    sliced.release
    [dense, sparse, part].each do |column|
      bytes = write(column)
      avro_type(bytes).to_json.should eq(%(["null","int","string"]))
      values(bytes).should eq([1, "a", nil, nil])
      read(bytes) do |result, field|
        members(result).should eq([{1, "1"}, {2, %("a")}, {0, "nil"}, {0, "nil"}])
        again = write(result.retain, field)
        avro_type(again).should eq(avro_type(bytes))
        values(again).should eq([1, "a", nil, nil])
      end
    end
  end

  it "writes unions with more than 63 types" do
    fields = (0...100).map { |i| Arrow::Field.new("m#{i}", DT.struct_type([Arrow::Field.new("x", DT.int32, nullable: false)]), nullable: false) }
    children = (0...100).map { |i| Arrow::StructArray.new(["x"], [int32(i).as(Arrow::ColumnArray)], 1, nil, fields[i].data_type).as(Arrow::ColumnArray) }
    column = Arrow::UnionArray.new(ids(99, 63, 64, 0), children, 4, DT.union(fields, :dense), buffer(0, 0, 0, 0))
    bytes = write(column, Arrow::Field.new("v", column.data_type, nullable: false))
    values(bytes).map(&.as(Hash)["x"]).should eq([99, 63, 64, 0])
    read(bytes) { |result, _| members(result).should eq([{99, "x=99"}, {63, "x=63"}, {64, "x=64"}, {0, "x=0"}]) }
  end

  it "writes nulls to unions of null alone" do
    bytes = write(Arrow::NullColumnArray.new(3), avro: AS.union([AS.null]))
    values(bytes).should eq([nil, nil, nil])
    read(bytes) { |column, _| column.should be_a(Arrow::NullColumnArray) }
  end

  it "refuses unions that Avro does not allow" do
    same = [Arrow::Field.new("a", DT.int16), Arrow::Field.new("b", DT.int32)]
    expect_raises(Arrow::Avro::SchemaError, %("a" and "b")) { Arrow::Avro::ArrowSchemaMapper.arrow_type_to_avro(DT.union(same)) }
    nested = [Arrow::Field.new("a", DT.union([Arrow::Field.new("b", DT.int32)]))]
    expect_raises(Arrow::Avro::SchemaError, "union itself") { Arrow::Avro::ArrowSchemaMapper.arrow_type_to_avro(DT.union(nested)) }

    fields = [Arrow::Field.new("n", DT.int32), Arrow::Field.new("s", DT.utf8_view)]
    column = Arrow::UnionArray.new(ids(0), [int32(1), text] of Arrow::ColumnArray, 1, DT.union(fields, :dense), buffer(0))
    expect_raises(Arrow::Avro::SchemaError, "2 types") { write(column, avro: AS.union([AS.null, AS.int, AS.string, AS.double])) }
  end

  it "rejects branches out of range" do
    bytes = write_rows(AS.union([AS.int, AS.string]), [1] of Arrow::Avro::Value)
    at = (0..bytes.size - 4).find! { |i| bytes[i, 4] == Bytes[2, 4, 0, 2] } + 2
    {4_u8, 1_u8}.each do |index|
      copy = bytes.dup
      copy[at] = index
      expect_raises(Arrow::Avro::CodecError, "branch") { read(copy) { } }
    end
  end

  it "does not allocate memory for the null items that a small file claims" do
    type = AS.array(AS.nullable(AS.fixed("F", 60_000)))
    bytes = write_rows(type, [::Array(Arrow::Avro::Value).new(50_000, nil)] of Arrow::Avro::Value)
    pool = Arrow::MemoryPool.new(limit_bytes: 64_i64 * 1024 * 1024)
    reader = Arrow::Avro::AvroBatchReader.new(IO::Memory.new(bytes), pool: pool)
    expect_raises(Arrow::Avro::CodecError, "expand") { reader.next_batch }
    pool.live_allocations.should eq(0)
  end
end

describe "Avro enums as dictionaries" do
  type = AS.enum("ns.Color", ["RED", "GREEN", "BLUE"], default_symbol: "RED")

  it "reads and writes them" do
    bytes = write_rows(AS.nullable(type), ["BLUE", nil, "RED"] of Arrow::Avro::Value)
    read(bytes) { |column, _| column.as(Arrow::Utf8ViewArray).to_a.should eq(["BLUE", nil, "RED"]) }
    read(bytes, enums_as_dictionary: true) do |column, field|
      field.data_type.should eq(DT.dictionary(DT.int32, DT.utf8_view))
      dictionary = column.as(Arrow::DictionaryArray)
      dictionary.keys.to_a.should eq([2, nil, 0])
      dictionary.values.as(Arrow::Utf8ViewArray).to_a.should eq(["RED", "GREEN", "BLUE"])
      copy = write(column.retain, field)
      avro_type(copy).to_json.should eq(AS.nullable(type).to_json)
      values(copy).should eq(["BLUE", nil, "RED"])
    end
  end

  it "does not repeat long symbols" do
    symbols = ["A" * 100_000, "B" * 13, "C" * 12]
    rows = ::Array(Arrow::Avro::Value).new(3_000) { |i| symbols[i % 3] }
    pool = Arrow::MemoryPool.new(limit_bytes: 4_i64 * 1024 * 1024)
    batch = Arrow::Avro::AvroBatchReader.new(IO::Memory.new(write_rows(AS.enum("E", symbols), rows)), pool: pool).next_batch.not_nil!
    batch.validate!(values: true)
    batch[0].as(Arrow::Utf8ViewArray).to_a.should eq(rows)
    batch.release
    pool.live_allocations.should eq(0)
  end

  it "rejects indices out of range" do
    bytes = write_rows(type, ["GREEN"] of Arrow::Avro::Value)
    at = (0..bytes.size - 3).find! { |i| bytes[i, 3] == Bytes[2, 2, 2] } + 2
    bytes[at] = 6
    expect_raises(Arrow::Avro::CodecError, "Enum") { read(bytes, enums_as_dictionary: true) { } }
  end

  it "writes an enum of several columns once" do
    metadata = {Arrow::Avro::ArrowSchemaMapper::ENUM_META_KEY => type.to_json}
    dictionary = DT.dictionary(DT.int32, DT.utf8_view)
    fields = {"a", "b"}.map { |name| Arrow::Field.new(name, dictionary, metadata: metadata) }
    schema = Arrow::Avro::ArrowSchemaMapper.from_arrow(Arrow::Schema.new(fields.to_a))
    Arrow::Avro::Schema.parse(schema.to_json).should eq(schema)
    field = Arrow::Field.new("a", dictionary, metadata: {Arrow::Avro::ArrowSchemaMapper::ENUM_META_KEY => %("int")})
    expect_raises(Arrow::Avro::SchemaError, "another type") { Arrow::Avro::ArrowSchemaMapper.from_arrow(Arrow::Schema.new([field])) }
  end
end

describe "Avro columns of other Arrow types" do
  it "writes small floating-point numbers" do
    column = Arrow::Float16Array.from_nullable([Arrow::Float16.new(1.5), nil, Arrow::Float16.new(Float64::INFINITY)])
    read(write(column)) { |result, _| result.as(Arrow::Float32Array).to_a.should eq([1.5_f32, nil, Float32::INFINITY]) }
  end

  it "writes list views and lists of fixed size" do
    validity = Arrow::ValidityBitmap.from_bools([true, false, true])
    view = Arrow::ListViewArray.new(buffer(2, 0, 1), buffer(2, 9, 2), int32(1, 2, nil, 4), 3, validity)
    values(write(view)).should eq([[nil, 4], nil, [2, nil]])
    validity = Arrow::ValidityBitmap.from_bools([true, false, true])
    values(write(Arrow::FixedSizeListArray.new(int32(1, 2, 3, 4, 5, nil), 2, 3, validity))).should eq([[1, 2], nil, [5, nil]])
    values(write(Arrow::FixedSizeListArray.new(int32, 0, 2))).should eq([[] of Arrow::Avro::Value, [] of Arrow::Avro::Value])
  end

  it "expands runs, slices and nulls included" do
    runs = Arrow::RunEndEncodedArray.new(int32(2, 3, 6, type: DT.int32), text("a", nil, "b"), 6)
    values(write(runs.slice(1, 4))).should eq(["a", nil, "b", "b"])
    values(write(runs)).should eq(["a", "a", nil, "b", "b", "b"])
    nested = Arrow::RunEndEncodedArray.new(int32(2, 3), Arrow::DictionaryArray.new(int32(1, nil), text("x", "y")), 3)
    values(write(nested)).should eq(["y", "y", nil])
  end

  it "looks up runs in any order" do
    runs = Arrow::RunEndEncodedArray.new(int32(2, 3, 6), int32(10, 20, 30), 6)
    list = Arrow::ListViewArray.new(buffer(4, 0, 1), buffer(2, 1, 3), runs, 3)
    values(write(list)).should eq([[30, 30], [10], [10, 20, 30]])
  end

  it "writes unions within dictionaries and runs" do
    union = -> do
      fields = [Arrow::Field.new("n", DT.int32), Arrow::Field.new("s", DT.utf8_view)]
      Arrow::UnionArray.new(ids(0, 1, 0), [int32(1, nil), text("a")] of Arrow::ColumnArray, 3, DT.union(fields, :dense), buffer(0, 0, 1))
    end
    values(write(Arrow::RunEndEncodedArray.new(int32(1, 3, 4), union.call, 4))).should eq([1, "a", "a", nil])
    column = Arrow::DictionaryArray.new(int32(1, nil, 0), union.call)
    values(write(column, Arrow::Field.new("v", DT.dictionary(DT.int32, column.values.data_type)))).should eq(["a", nil, 1])
    values(write(Arrow::ConstantArray.new(union.call.slice(1, 1), 2))).should eq(["a", "a"])
  end

  it "keeps whether nested values may be null" do
    item = Arrow::Field.new("item", DT.int32, nullable: false)
    fields = [
      Arrow::Field.new("l", DT.list(item), nullable: false),
      Arrow::Field.new("s", DT.struct_type([item, Arrow::Field.new("n", DT.int32)])),
      Arrow::Field.new("m", DT.map(Arrow::Field.new("key", DT.utf8_view, nullable: false), Arrow::Field.new("value", DT.int32, nullable: false))),
    ]
    schema = Arrow::Schema.new(fields)
    avro = Arrow::Avro::ArrowSchemaMapper.from_arrow(schema)
    avro.fields[0].schema.to_json.should eq(%({"type":"array","items":"int"}))
    Arrow::Avro::ArrowSchemaMapper.to_arrow(avro).should eq(schema)
  end
end

describe "Avro unions of values" do
  it "tells containers apart by what they contain" do
    union = AS.parse(<<-JSON)
      ["null", {"type":"map","values":"long"},
       {"type":"record","name":"A","fields":[{"name":"x","type":"string"}]},
       {"type":"record","name":"B","fields":[{"name":"x","type":"string"},{"name":"y","type":["null",{"type":"array","items":"int"}]}]},
       {"type":"record","name":"C","fields":[{"name":"x","type":{"type":"map","values":"double"}}]},
       {"type":"record","name":"D","fields":[{"name":"n","type":"long"}]}]
      JSON
    items = [1] of Arrow::Avro::Value
    {
      {"x" => 5_i64} of String => Arrow::Avro::Value => 1,
      {"x" => "a"} of String => Arrow::Avro::Value => 2,
      {"x" => "a", "y" => items} of String => Arrow::Avro::Value => 3,
      {"x" => {"k" => 0.5} of String => Arrow::Avro::Value} of String => Arrow::Avro::Value => 4,
      {"x" => {"k" => 1_i64} of String => Arrow::Avro::Value} of String => Arrow::Avro::Value => 4,
      {"n" => 1_i64} of String => Arrow::Avro::Value => 5,
      {"n" => 1_i64, "m" => 2_i64} of String => Arrow::Avro::Value => 1,
    }.each do |value, branch|
      bytes = Arrow::Avro::BinaryEncoder.encode(union, value)
      bytes[0].should eq(branch * 2)
      Arrow::Avro::BinaryDecoder.decode(union, bytes).should eq(value)
    end
  end
end
