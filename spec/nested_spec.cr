require "./spec_helper"

private alias AS = Arrow::Avro::Schema
private alias DT = Arrow::DataType

# Writes columns of `schema` and yields the file and the batch that is read from it.
private def round_trip(schema : Arrow::Schema, columns : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool, & : Bytes, Arrow::RecordBatch ->) : Nil
  batch = Arrow::RecordBatch.new(schema, columns)
  io = IO::Memory.new
  begin
    Arrow::Avro::Format.new.write_batches(io, schema, [batch])
  ensure
    batch.release
  end
  read(io.to_slice, pool) { |result| yield io.to_slice, result }
  pool.live_allocations.should eq(0)
end

private def read(bytes : Bytes, pool = Arrow::MemoryPool.new, batch_size : Int32 = 1_000_000, nested_as_json : Bool = false, & : Arrow::RecordBatch ->) : Nil
  reader = Arrow::Avro::AvroBatchReader.new(IO::Memory.new(bytes), pool: pool, batch_size: batch_size, nested_as_json: nested_as_json)
  reader.each_batch do |batch|
    yield batch
  ensure
    batch.release
  end
end

private def required(name : String, type : DT) : Arrow::Field
  Arrow::Field.new(name, type, nullable: false)
end

private def avro_schema(bytes : Bytes) : AS
  Arrow::Avro::OcfReader.new(IO::Memory.new(bytes)).schema
end

private def rows(bytes : Bytes) : Array(Arrow::Avro::Value)
  Arrow::Avro::OcfReader.new(IO::Memory.new(bytes)).read_all
end

# Value of any column as something that can be compared.
private def value(column : Arrow::ColumnArray, row : Int32) : String
  return "null" if column.null?(row)
  case column
  when Arrow::StructArray
    fields = column.field_names.map_with_index { |name, i| "#{name}: #{value(column.child(i), row)}" }
    "{#{fields.join(", ")}}"
  when Arrow::ListArray
    first, last = column.value_range(row)
    "[#{(first...last).join(", ") { |i| value(column.values, i) }}]"
  when Arrow::MapArray
    first, last = column.entry_range(row)
    "{#{(first...last).join(", ") { |i| "#{value(column.keys, i)} => #{value(column.values, i)}" }}}"
  when Arrow::Int32Array, Arrow::Int64Array, Arrow::Float64Array, Arrow::Utf8ViewArray
    column[row].to_s
  else
    column.class.to_s
  end
end

private def offsets(pool, *values : Int32) : Arrow::AlignedBuffer
  bytes = Slice.new(values.size) { |i| values[i] }
  Arrow::AlignedBuffer.from_bytes(bytes.to_unsafe_bytes, pool: pool)
end

describe "Avro nested columns" do
  it "reads records, arrays, and maps as structs, lists, and maps" do
    bytes = File.read("#{__DIR__}/fixtures/java_zstandard.avro").to_slice
    pool = Arrow::MemoryPool.new
    {1, 7, 1000}.each do |batch_size|
      row = 0
      read(bytes, pool, batch_size) do |batch|
        batch.schema.fields.map(&.data_type).should eq([
          DT.int64, DT.utf8_view, DT.timestamp(Arrow::TimeUnit::Microsecond, "UTC"), DT.timestamp(Arrow::TimeUnit::Millisecond),
          DT.list(DT.utf8_view), DT.map(required("key", DT.utf8_view), required("value", DT.int32)),
          DT.struct_type([required("x", DT.float64), required("path", DT.list(required("item", DT.struct_type([required("n", DT.int32)]))))]),
          DT.decimal128(38, 2), DT.interval,
        ])
        batch.row_count.times do |i|
          value(batch[4], i).should eq("[#{(0...row % 4).join(", ") { |j| j == 1 ? "null" : "t#{j}" }}]")
          value(batch[5], i).should eq(row.odd? ? "{k#{row} => #{row}}" : "{}")
          place = "{x: #{row / 2}, path: [#{(0...row % 3).join(", ") { |j| "{n: #{j * row}}" }}]}"
          value(batch[6], i).should eq(row % 5 == 2 ? "null" : place)
          batch[7].as(Arrow::Decimal128Array).values_ptr[i].should eq(row.to_i128 * (row.odd? ? -1 : 1) * 10_i128 ** (row % 30))
          batch[8].as(Arrow::IntervalArray)[i].should eq(Arrow::IntervalMonthDayNano.new(row, row * 2, row.to_i64 * 3_000_000))
          row += 1
        end
      end
      row.should eq(40)
      pool.live_allocations.should eq(0)
    end
  end

  it "writes structs, lists, and maps with nulls at every level" do
    pool = Arrow::MemoryPool.new
    item = Arrow::StructArray.new(["n", "s"], [
      Arrow::Int32Array.from_nullable([1, nil, 3, 4], pool: pool).as(Arrow::ColumnArray),
      Arrow::Utf8ViewArray.from_nullable(["a", "b", nil, "d"], pool: pool).as(Arrow::ColumnArray),
    ], 4, Arrow::ValidityBitmap.from_bools([true, true, false, true], pool: pool))
    list = Arrow::ListArray.new(offsets(pool, 0, 2, 2, 4), item, 3, Arrow::ValidityBitmap.from_bools([true, false, true], pool: pool))
    entries = Arrow::StructArray.new(["key", "value"], [
      Arrow::Utf8ViewArray.from_values(["x", "y"], pool: pool).as(Arrow::ColumnArray),
      Arrow::Int64Array.from_nullable([5_i64, nil], pool: pool).as(Arrow::ColumnArray),
    ])
    map = Arrow::MapArray.new(offsets(pool, 0, 0, 2, 2), entries, 3)
    schema = Arrow::Schema.new([Arrow::Field.new("l", list.data_type), Arrow::Field.new("m", map.data_type, nullable: false)])
    round_trip(schema, [list, map] of Arrow::ColumnArray, pool) do |bytes, batch|
      batch.schema.should eq(schema)
      (0...3).map { |i| value(batch[0], i) }.should eq(["[{n: 1, s: a}, {n: null, s: b}]", "null", "[null, {n: 4, s: d}]"])
      (0...3).map { |i| value(batch[1], i) }.should eq(["{}", "{x => 5, y => null}", "{}"])
      rows(bytes)[0].should eq({"l" => [{"n" => 1, "s" => "a"}, {"n" => nil, "s" => "b"}], "m" => {} of String => Arrow::Avro::Value})
      # Named types have distinct names, and the result is valid for other readers.
      avro_schema(bytes).to_json.should contain(%("name":"record_l_item"))
    end
  end

  it "writes maps with other keys as arrays of entries" do
    pool = Arrow::MemoryPool.new
    entries = Arrow::StructArray.new(["key", "value"], [
      Arrow::Int32Array.from_values([1, 2, 3], pool: pool).as(Arrow::ColumnArray),
      Arrow::Utf8ViewArray.from_values(["a", "b", "c"], pool: pool).as(Arrow::ColumnArray),
    ])
    map = Arrow::MapArray.new(offsets(pool, 0, 2, 3), entries, 2)
    schema = Arrow::Schema.new([Arrow::Field.new("m", map.data_type)])
    round_trip(schema, [map] of Arrow::ColumnArray, pool) do |bytes, batch|
      batch.schema.should eq(schema)
      value(batch[0], 0).should eq("{1 => a, 2 => b}")
      type = avro_schema(bytes).fields[0].schema.non_null_branch.not_nil!
      {type.kind.array?, type.logical_type}.should eq({true, "map"})
    end
  end

  it "reads records that contain themselves as text" do
    schema = AS.parse(%({"type":"record","name":"L","fields":[{"name":"v","type":["null","int","string"]},{"name":"next","type":["null","L"]}]}))
    io = IO::Memory.new
    inner = {"v" => "x", "next" => nil} of String => Arrow::Avro::Value
    Arrow::Avro::OcfWriter.open(io, schema) { |writer| writer.append({"v" => 1, "next" => inner} of String => Arrow::Avro::Value) }
    read(io.to_slice) do |batch|
      batch[0].as(Arrow::UnionArray).type_id(0).should eq(1)
      batch[1].as(Arrow::Utf8ViewArray)[0].should eq(%({"v":"x","next":null}))
    end
  end

  it "reads nested values as JSON on request" do
    bytes = File.read("#{__DIR__}/fixtures/java_null.avro").to_slice
    format = Arrow::Avro::Format.new(codec: Arrow::Avro::OcfCodec::Null, nested_as_json: true)
    format.read_metadata(IO::Memory.new(bytes)).schema.field("place").data_type.should eq(DT.utf8_view)
    batches = format.read_all(IO::Memory.new(bytes), Arrow::File::ReadOptions.new)
    batches[0][4].as(Arrow::Utf8ViewArray)[3].should eq(%(["t0",null,"t2"]))
    batches[0][5].as(Arrow::Utf8ViewArray)[1].should eq(%({"k1":1}))
    batches[0][6].as(Arrow::Utf8ViewArray)[4].should eq(%({"x":2.0,"path":[{"n":0}]}))
    batches.each(&.release)
  end

  it "reads files whose values are not records" do
    io = IO::Memory.new
    Arrow::Avro::OcfWriter.open(io, AS.array(AS.int)) do |writer|
      writer.append([1, 2] of Arrow::Avro::Value)
      writer.append([] of Arrow::Avro::Value)
    end
    read(io.to_slice) do |batch|
      batch.schema.column_names.should eq(["value"])
      {value(batch[0], 0), value(batch[0], 1)}.should eq({"[1, 2]", "[]"})
    end
  end

  it "skips nested columns that are not projected" do
    bytes = File.read("#{__DIR__}/fixtures/java_deflate.avro").to_slice
    pool = Arrow::MemoryPool.new
    reader = Arrow::Avro::AvroBatchReader.new(IO::Memory.new(bytes), pool: pool, projection: [8, 0, 8])
    batches = reader.read_all
    batches.sum(&.row_count).should eq(40)
    batches[0][1].as(Arrow::Int64Array)[39].should eq(39)
    batches[0][2].as(Arrow::IntervalArray)[39].should eq(batches[0][0].as(Arrow::IntervalArray)[39])
    batches.each(&.release)
    pool.live_allocations.should eq(0)
  end

  it "alters names that Avro does not allow, and restores them" do
    pool = Arrow::MemoryPool.new
    names = ["a b", "1st", "é", "", "ok", "a_x20b", "ok"]
    fields = names.map { |name| Arrow::Field.new(name, DT.struct_type([{"x-y", DT.int32}]), nullable: false) }
    columns = names.map_with_index { |_, i| Arrow::StructArray.new(["x-y"], [Arrow::Int32Array.from_values([i], pool: pool).as(Arrow::ColumnArray)]).as(Arrow::ColumnArray) }
    round_trip(Arrow::Schema.new(fields), columns, pool) do |bytes, batch|
      batch.schema.column_names.should eq(names)
      value(batch[6], 0).should eq("{x-y: 6}")
      schema = avro_schema(bytes)
      schema.fields.map(&.name).should eq(["a_x20b", "_1st", "_xE9", "_", "ok", "a_x20b_2", "ok_2"])
      schema.fields.map(&.schema.name).uniq!.size.should eq(7)
    end
  end
end

describe "Avro logical types in columns" do
  it "tells timestamps with and without a timezone apart" do
    pool = Arrow::MemoryPool.new
    units = {
      {Arrow::TimeUnit::Second, "micros", 1_000_000_i64}, {Arrow::TimeUnit::Millisecond, "millis", 1_i64},
      {Arrow::TimeUnit::Microsecond, "micros", 1_i64}, {Arrow::TimeUnit::Nanosecond, "nanos", 1_i64},
    }
    units.each do |unit, suffix, factor|
      { {nil, "local-timestamp"}, {"UTC", "timestamp"} }.each do |zone, prefix|
        type = DT.timestamp(unit, zone)
        column = Arrow::Int64Array.from_values([-1_i64, 1_700_000_000_i64], pool: pool, data_type: type)
        round_trip(Arrow::Schema.new([Arrow::Field.new("t", type)]), [column] of Arrow::ColumnArray, pool) do |bytes, batch|
          avro_schema(bytes).fields[0].schema.non_null_branch.not_nil!.logical_type.should eq("#{prefix}-#{suffix}")
          batch.schema[0].data_type.timezone.should eq(zone)
          batch[0].as(Arrow::Int64Array).to_a.should eq([-factor, 1_700_000_000_i64 * factor])
        end
      end
    end
  end

  it "keeps times and UUIDs" do
    schema = AS.record("R", [
      Arrow::Avro::Field.new("ms", AS.time_millis),
      Arrow::Avro::Field.new("us", AS.nullable(AS.time_micros)),
      Arrow::Avro::Field.new("text", AS.uuid),
      Arrow::Avro::Field.new("raw", AS.fixed("Id", 16, logical_type: "uuid")),
    ])
    id = "f81d4fae-7dec-11d0-a765-00a0c91e6bf6"
    row = {"ms" => 86_399_999, "us" => 86_399_999_999_i64, "text" => id, "raw" => id.delete('-').hexbytes} of String => Arrow::Avro::Value
    io = IO::Memory.new
    Arrow::Avro::OcfWriter.open(io, schema) { |writer| writer.append(row) }
    read(io.to_slice) do |batch|
      batch.schema.fields.map(&.data_type).should eq([
        DT.time32(Arrow::TimeUnit::Millisecond), DT.time64(Arrow::TimeUnit::Microsecond), DT.fixed_size_binary(16), DT.fixed_size_binary(16),
      ])
      batch.schema.fields[2, 2].map(&.metadata.not_nil!["ARROW:extension:name"]).should eq(["arrow.uuid", "arrow.uuid"])
      batch[2].as(Arrow::FixedSizeBinaryArray)[0].should eq(row["raw"])
      copy = IO::Memory.new
      writer = Arrow::Avro::AvroWriter.new(copy, batch.schema)
      writer.write_batch(batch)
      writer.close
      types = avro_schema(copy.to_slice).fields.map { |field| field.schema.non_null_branch || field.schema }
      types.map { |type| {type.kind.avro_name, type.logical_type} }.should eq([{"int", "time-millis"}, {"long", "time-micros"}, {"fixed", "uuid"}, {"fixed", "uuid"}])
      rows(copy.to_slice).should eq([row.merge({"text" => row["raw"]})])
    end
  end

  it "writes intervals and durations" do
    pool = Arrow::MemoryPool.new
    intervals = [Arrow::IntervalMonthDayNano.new(14, 3, 4_000_000_i64), nil]
    columns = [
      Arrow::IntervalArray.from_month_day_nano(intervals, pool: pool).as(Arrow::ColumnArray),
      Arrow::IntervalArray.from_year_month([14, nil], pool: pool).as(Arrow::ColumnArray),
      Arrow::IntervalArray.from_day_time([Arrow::IntervalDayTime.new(3, 4), nil], pool: pool).as(Arrow::ColumnArray),
    ]
    Arrow::TimeUnit.each { |unit| columns << Arrow::Int64Array.from_values([-5_i64, 5_i64], pool: pool, data_type: DT.duration(unit)) }
    schema = Arrow::Schema.new(columns.map_with_index { |column, i| Arrow::Field.new("c#{i}", column.data_type) })
    round_trip(schema, columns, pool) do |bytes, batch|
      batch[0].as(Arrow::IntervalArray).to_a.should eq(intervals)
      batch[1].as(Arrow::IntervalArray)[0].should eq(Arrow::IntervalMonthDayNano.new(14, 0, 0_i64))
      batch[2].as(Arrow::IntervalArray)[0].should eq(Arrow::IntervalMonthDayNano.new(0, 3, 4_000_000_i64))
      (3...7).each do |i|
        batch.schema[i].data_type.should eq(schema[i].data_type)
        batch[i].as(Arrow::Int64Array).to_a.should eq([-5_i64, 5_i64])
      end
      rows(bytes)[0].as(Hash)["c0"].should eq(Bytes[14, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0])
    end

    [Arrow::IntervalMonthDayNano.new(-1, 0, 0_i64), Arrow::IntervalMonthDayNano.new(0, 0, 1_i64)].each do |interval|
      column = Arrow::IntervalArray.from_month_day_nano([interval], pool: pool)
      expect_raises(Arrow::Avro::CodecError) { round_trip(Arrow::Schema.new([Arrow::Field.new("i", DT.interval)]), [column] of Arrow::ColumnArray, pool) { } }
    end
  end

  it "writes decimals to fixed types of any size" do
    {1, 4, 16, 17, 40}.each do |size|
      fixed = AS.decimal(38, 0, fixed_name: "D", fixed_size: size)
      largest = size >= 16 ? 10_i128 ** 38 - 1 : (1_i128 << (size * 8 - 1)) - 1
      [0_i128, 1_i128, -1_i128, largest, ~largest].each do |unscaled|
        bytes = Arrow::Avro::LogicalTypes.encode_decimal(unscaled, fixed_size: size)
        bytes.size.should eq(size)
        Arrow::Avro::LogicalTypes.decode_decimal(bytes).should eq(unscaled)
      end
      expect_raises(Arrow::Avro::CodecError) { Arrow::Avro::LogicalTypes.encode_decimal(largest + 1, fixed_size: size) } if size < 16

      type = DT.decimal128(38, 0)
      column = Arrow::Decimal128Array.from_nullable([-largest, nil], 38, 0)
      schema = Arrow::Schema.new([Arrow::Field.new("d", type)])
      batch = Arrow::RecordBatch.new(schema, [column] of Arrow::ColumnArray)
      io = IO::Memory.new
      writer = Arrow::Avro::AvroWriter.new(io, schema, avro_schema: AS.record("R", [Arrow::Avro::Field.new("d", AS.nullable(fixed))]))
      writer.write_batch(batch)
      writer.close
      batch.release
      read(io.to_slice) { |result| result[0].as(Arrow::Decimal128Array).values_ptr[0].should eq(-largest) }
    end
  end

  it "writes dictionaries, constants, and enums" do
    pool = Arrow::MemoryPool.new
    schema = Arrow::Schema.new([
      Arrow::Field.new("d", DT.dictionary(DT.int32, DT.utf8_view)),
      Arrow::Field.new("c", DT.int64),
      Arrow::Field.new("n", DT.int64),
      Arrow::Field.new("e", DT.utf8_view),
    ])
    columns = [
      Arrow::DictionaryArray.new(Arrow::Int32Array.from_nullable([1, nil, 0], pool: pool), Arrow::Utf8ViewArray.from_values(["a", "b"], pool: pool)),
      Arrow::ConstantArray.new(Arrow::Int64Array.from_values([7_i64], pool: pool), 3),
      Arrow::ConstantArray.new(Arrow::Int64Array.from_nullable([nil] of Int64?, pool: pool), 3),
      Arrow::Utf8ViewArray.from_values(["Y", "X", "Y"], pool: pool),
    ] of Arrow::ColumnArray
    avro = Arrow::Avro::ArrowSchemaMapper.from_arrow(schema)
    fields = avro.fields[0, 3] + [Arrow::Avro::Field.new("e", AS.enum("E", ["X", "Y"]))]
    batch = Arrow::RecordBatch.new(schema, columns)
    io = IO::Memory.new
    writer = Arrow::Avro::AvroWriter.new(io, schema, avro_schema: AS.record("R", fields))
    writer.write_batch(batch)
    writer.close
    batch.release
    pool.live_allocations.should eq(0)
    rows(io.to_slice).should eq([
      {"d" => "b", "c" => 7_i64, "n" => nil, "e" => "Y"},
      {"d" => nil, "c" => 7_i64, "n" => nil, "e" => "X"},
      {"d" => "a", "c" => 7_i64, "n" => nil, "e" => "Y"},
    ])
  end
end
