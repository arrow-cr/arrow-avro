require "./spec_helper"

private SYNC = Bytes.new(16, 0xAB_u8)

private def zigzag(value : Int64) : Bytes
  io = IO::Memory.new
  Arrow::Avro::BinaryEncoder.write_zigzag_long(io, value)
  io.to_slice
end

# Builds an OCF file by hand so that headers and payloads can be corrupt.
private def raw_ocf(schema : String, payload : Bytes, count : Int64 = 1_i64, size : Int64 = payload.size.to_i64, codec : String = "null") : Bytes
  io = IO::Memory.new
  io.write(Arrow::Avro::OCF_MAGIC)
  io.write(zigzag(2_i64))
  Arrow::Avro::BinaryEncoder.write_string(io, "avro.schema")
  Arrow::Avro::BinaryEncoder.write_string(io, schema)
  Arrow::Avro::BinaryEncoder.write_string(io, "avro.codec")
  Arrow::Avro::BinaryEncoder.write_string(io, codec)
  io.write(zigzag(0_i64))
  io.write(SYNC)
  io.write(zigzag(count))
  io.write(zigzag(size))
  io.write(payload)
  io.write(SYNC)
  io.to_slice
end

private def record_of(type : String) : String
  %({"type":"record","name":"R","fields":[{"name":"f","type":#{type}}]})
end

private def read_arrow(bytes : Bytes, projection : Array(Int32)? = nil, nested_as_json : Bool = false, & : Arrow::RecordBatch ->) : Nil
  pool = Arrow::MemoryPool.new
  begin
    reader = Arrow::Avro::AvroBatchReader.new(IO::Memory.new(bytes, writable: false), pool: pool, projection: projection, nested_as_json: nested_as_json)
    reader.each_batch do |batch|
      yield batch
    ensure
      batch.release
    end
  ensure
    pool.live_allocations.should eq(0)
  end
end

private def read_values(bytes : Bytes) : Array(Arrow::Avro::Value)
  Arrow::Avro::OcfReader.new(IO::Memory.new(bytes, writable: false)).read_all
end

# Asserts that the row, columnar, and stream readers all reject `bytes`.
private def expect_corrupt(bytes : Bytes, file = __FILE__, line = __LINE__) : Nil
  expect_raises(Arrow::Avro::Error, file: file, line: line) { read_values(bytes) }
  expect_raises(Arrow::Avro::Error, file: file, line: line) { read_arrow(bytes) { } }
  pool = Arrow::MemoryPool.new
  expect_raises(Arrow::Avro::Error, file: file, line: line) do
    options = Arrow::File::ReadOptions.new(pool: pool)
    Arrow::Avro::Format.new.read_all(IO::Sized.new(IO::Memory.new(bytes), bytes.size.to_u64), options)
  end
  pool.live_allocations.should eq(0)
end

private def write_batch(field : Arrow::Field, column : Arrow::ColumnArray, avro_schema : Arrow::Avro::Schema? = nil) : Bytes
  schema = Arrow::Schema.new([field])
  batch = Arrow::RecordBatch.new(schema, [column.as(Arrow::ColumnArray)])
  io = IO::Memory.new
  begin
    writer = Arrow::Avro::AvroWriter.new(io, schema, codec: Arrow::Avro::OcfCodec::Null, avro_schema: avro_schema)
    writer.write_batch(batch)
    writer.close
  ensure
    batch.release
  end
  io.to_slice
end

describe "Avro corrupt input" do
  it "rejects values nested too deeply instead of overflowing the stack" do
    list = %({"type":"record","name":"R","fields":[{"name":"f","type":["null","R"]}]})
    payload = Bytes.new(200_001, 2_u8)
    payload[-1] = 0_u8
    expect_corrupt(raw_ocf(list, payload))
    # A record that directly contains itself never ends and consumes no input.
    expect_corrupt(raw_ocf(%({"type":"record","name":"R","fields":[{"name":"f","type":"R"}]}), Bytes.empty))
  end

  it "rejects counts of zero-width values that the input size cannot bound" do
    huge = 1_i64 << 60
    expect_corrupt(raw_ocf(record_of(%("null")), Bytes.empty, count: huge))
    payload = zigzag(huge) + zigzag(0_i64)
    expect_corrupt(raw_ocf(record_of(%({"type":"array","items":"null"})), payload))
  end

  it "rejects counts and lengths that overflow" do
    array = record_of(%({"type":"array","items":"int"}))
    expect_corrupt(raw_ocf(array, zigzag(Int64::MIN) + zigzag(0_i64)))
    {Int64::MAX, 1_i64 << 40, Int32::MAX.to_i64}.each do |length|
      expect_corrupt(raw_ocf(record_of(%("string")), zigzag(length)))
      expect_corrupt(raw_ocf(record_of(%("bytes")), zigzag(length)))
      expect_corrupt(raw_ocf(record_of(%("int")), Bytes[2], size: length))
    end
    expect_corrupt(raw_ocf(record_of(%({"type":"fixed","name":"F","size":4294967296})), Bytes[2]))
  end

  it "does not allocate for lengths the stream cannot satisfy" do
    before = GC.stats.total_bytes
    io = IO::Sized.new(IO::Memory.new(zigzag(2_000_000_000_i64)), 100_u64)
    expect_raises(Arrow::Avro::CodecError) { Arrow::Avro::BinaryDecoder.read_bytes(io) }
    snappy = Bytes[0xff, 0xff, 0xff, 0xff, 0x07, 0, 0, 0, 0]
    expect_corrupt(raw_ocf(record_of(%("int")), snappy, codec: "snappy"))
    (GC.stats.total_bytes - before).should be < 100_000_000
  end

  # binary-rejections.json of Apache Avro.
  it "rejects the malformed values that every Avro implementation must reject" do
    enum_type = %({"type":"enum","name":"E","symbols":["A","B"]})
    {
      { %("long"), "80808080808080808080" },
      { %("int"), "8080808080" },
      { %({"type":"array","items":"int"}), "ffffffffffffffffff0102" },
      { %("bytes"), "01" },
      { %("string"), "01" },
      { %(["null","int"]), "01" },
      { %(["null","int"]), "0a" },
      {enum_type, "01"},
      {enum_type, "0a"},
    }.each do |type, hex|
      expect_corrupt(raw_ocf(record_of(type), hex.hexbytes))
      expect_raises(Arrow::Avro::CodecError) { read_arrow(raw_ocf(record_of(type), hex.hexbytes), projection: [] of Int32) { } }
      schema = Arrow::Avro::Schema.parse(type)
      expect_raises(Arrow::Avro::CodecError) { Arrow::Avro::BinaryDecoder.skip(IO::Memory.new(hex.hexbytes), schema) }
    end
  end

  it "rejects invalid booleans, strings that are not UTF-8, and overlong integers" do
    expect_corrupt(raw_ocf(record_of(%("boolean")), Bytes[2]))
    expect_corrupt(raw_ocf(record_of(%("string")), Bytes[4, 0xff, 0xfe]))
    expect_corrupt(raw_ocf(record_of(%("string")), zigzag(9_i64) + "abcdefg".to_slice + Bytes[0xc3, 0x28]))
    expect_corrupt(raw_ocf(record_of(%({"type":"map","values":"int"})), Bytes[2, 2, 0xff, 2, 0]))
    # Five bytes hold 32 bits, and ten bytes 64.
    expect_corrupt(raw_ocf(record_of(%("int")), Bytes[0x80, 0x80, 0x80, 0x80, 0x80, 0]))
    expect_corrupt(raw_ocf(record_of(%("int")), Bytes[0xff, 0xff, 0xff, 0xff, 0x1f]))
    expect_corrupt(raw_ocf(record_of(%("long")), Bytes.new(9, 0xff_u8) + Bytes[2]))
    read_values(raw_ocf(record_of(%("long")), Bytes.new(9, 0xff_u8) + Bytes[1])).should eq([{"f" => Int64::MIN}])
    read_values(raw_ocf(record_of(%("int")), Bytes[0xff, 0xff, 0xff, 0xff, 0x0f])).should eq([{"f" => Int32::MIN}])
  end

  it "does not write strings that are not UTF-8" do
    field = Arrow::Field.new("v", Arrow::DataType.binary_view, nullable: false)
    column = Arrow::BinaryViewArray.from_values([Bytes[0xff]])
    string = Arrow::Avro::Schema.record("R", [Arrow::Avro::Field.new("v", Arrow::Avro::Schema.string)])
    expect_raises(Arrow::Avro::CodecError) { write_batch(field, column, string) }
    expect_raises(Arrow::Avro::CodecError) { Arrow::Avro::BinaryEncoder.encode(Arrow::Avro::Schema.string, String.new(Bytes[0xff])) }
  end

  it "limits the size of a decompressed block" do
    {"deflate", "snappy", "zstandard", "bzip2", "xz"}.each do |name|
      codec = Arrow::Avro::OcfCodec.from_avro_name(name)
      payload = zigzag(100_000_i64) + Bytes.new(100_000)
      bytes = raw_ocf(record_of(%("bytes")), codec.compress(payload), codec: name)
      read = ->(limit : Int32) {
        Arrow::Avro::Format.new(codec: codec, max_block_size: limit).read_all(IO::Memory.new(bytes), Arrow::File::ReadOptions.new)
      }
      expect_raises(Arrow::Avro::CodecError, /larger than/) { read.call(payload.size - 1) }
      batches = read.call(payload.size)
      batches.sum(&.row_count).should eq(1)
      batches.each(&.release)
    end
  end

  it "rejects list counts that the block cannot hold before allocating" do
    before = GC.stats.total_bytes
    items = %({"type":"array","items":"long"})
    expect_corrupt(raw_ocf(record_of(items), zigzag(Int32::MAX.to_i64) + Bytes[2]))
    expect_corrupt(raw_ocf(record_of(%({"type":"map","values":"int"})), zigzag(1_000_000_i64) + Bytes[2]))
    # The block claims more bytes than there are.
    expect_corrupt(raw_ocf(record_of(items), zigzag(-1_i64) + zigzag(100_i64) + Bytes[2, 0]))
    (GC.stats.total_bytes - before).should be < 100_000_000
  end

  it "rejects small inputs that expand without bound" do
    # Each level doubles the values of a record, none of which occupies any bytes.
    level = %("null")
    25.times { |i| level = %({"type":"record","name":"R#{i}","fields":[{"name":"a","type":#{level}},{"name":"b","type":#{i == 0 ? level : %("R#{i - 1}")}}]}) }
    expect_raises(Arrow::Avro::SchemaError, /nested values/) { Arrow::Avro::Schema.parse(level) }

    # Through unions the value is bounded, but not the number of columns.
    level = %("int")
    25.times { |i| level = %({"type":"record","name":"R#{i}","fields":[{"name":"a","type":["null",#{level}]},{"name":"b","type":["null",#{i == 0 ? level : %("R#{i - 1}")}]}]}) }
    expect_raises(Arrow::Avro::SchemaError, /columns/) { read_arrow(raw_ocf(record_of(level), Bytes[0, 0])) { } }

    # Null structs of many fields in a list.
    fields = (0...2_000).map { |i| %({"name":"f#{i}","type":"long"}) }.join(',')
    type = %({"type":"array","items":["null",{"type":"record","name":"W","fields":[#{fields}]}]})
    payload = zigzag(100_000_i64) + Bytes.new(100_001)
    expect_raises(Arrow::Avro::CodecError, /expand/) { read_arrow(raw_ocf(record_of(type), payload)) { } }

    # Defaults that contain defaults twice each.
    level = %("int")
    40.times { |i| level = %({"type":"record","name":"R#{i}","fields":[{"name":"a","type":[#{level},"null"],"default":#{i == 0 ? 1 : "{}"}},{"name":"b","type":[#{i == 0 ? %("int") : %("R#{i - 1}")},"null"],"default":#{i == 0 ? 1 : "{}"}}]}) }
    reader = Arrow::Avro::Schema.parse(%({"type":"record","name":"R","fields":[{"name":"z","type":#{level},"default":{}}]}))
    writer = Arrow::Avro::Schema.parse(%({"type":"record","name":"R","fields":[]}))
    expect_raises(Arrow::Avro::ResolutionError, /parts/) { Arrow::Avro::BinaryDecoder.decode(writer, Bytes.empty, reader_schema: reader) }
  end

  it "rejects text that expands without bound" do
    # Every item is one byte in the file and a megabyte of text.
    type = %({"type":"array","items":{"type":"enum","name":"E","symbols":["#{"A" * 1_000_000}"]}})
    payload = zigzag(2_000_i64) + Bytes.new(2_001)
    expect_raises(Arrow::Avro::CodecError, /expand/) { read_arrow(raw_ocf(record_of(type), payload), nested_as_json: true) { } }
  end

  it "counts fixed values without bytes" do
    type = Arrow::Avro::Schema.parse(%({"type":"array","items":{"type":"fixed","name":"F","size":0}}))
    block = zigzag(1_000_000_i64)
    expect_raises(Arrow::Avro::CodecError, "without bytes") { Arrow::Avro::BinaryDecoder.decode(type, block + block + Bytes[0]) }
  end

  it "rejects union branches that do not exist" do
    {7_i64, -3_i64, 1_i64 << 40}.each do |branch|
      bytes = raw_ocf(record_of(%(["null","int"])), zigzag(branch) + Bytes[2])
      expect_corrupt(bytes)
      expect_raises(Arrow::Avro::CodecError) { read_arrow(bytes, projection: [] of Int32) { } }
    end
  end

  it "rejects blocks with bytes left over after the last record" do
    expect_corrupt(raw_ocf(record_of(%("int")), Bytes[2, 4]))
  end

  it "rejects a corrupted sync marker" do
    bytes = raw_ocf(record_of(%("int")), Bytes[2])
    read_values(bytes).size.should eq(1)
    bytes[-1] ^= 1_u8
    expect_corrupt(bytes)
  end
end

describe "Avro schema compatibility" do
  it "matches named types by unqualified name when resolving" do
    writer = Arrow::Avro::Schema.parse(%({"type":"record","name":"a.T","fields":[{"name":"x","type":"int"}]}))
    reader = Arrow::Avro::Schema.parse(%({"type":"record","name":"b.T","fields":[{"name":"x","type":"long"}]}))
    Arrow::Avro::BinaryDecoder.decode(writer, Bytes[2], reader_schema: reader).should eq({"x" => 1_i64})

    # A union still prefers the branch whose full name matches.
    union = Arrow::Avro::Schema.parse(<<-JSON)
      [{"type":"record","name":"b.T","fields":[{"name":"y","type":"int","default":0}]},
       {"type":"record","name":"a.T","fields":[{"name":"x","type":"long"}]}]
      JSON
    Arrow::Avro::BinaryDecoder.decode(writer, Bytes[2], reader_schema: union).should eq({"x" => 1_i64})
  end

  it "matches fields by name before their aliases" do
    writer = Arrow::Avro::Schema.parse(%({"type":"record","name":"T","fields":[{"name":"a","type":"int"},{"name":"b","type":"int"}]}))
    data = Bytes[2, 4]
    # The first field was called "b" once, but "b" is a field of its own now.
    reader = Arrow::Avro::Schema.parse(%({"type":"record","name":"T","fields":[{"name":"c","type":"int","aliases":["b"],"default":9},{"name":"b","type":"int"}]}))
    Arrow::Avro::BinaryDecoder.decode(writer, data, reader_schema: reader).should eq({"c" => 9, "b" => 2})
    # An old field called "b" does not overwrite the field "a".
    reader = Arrow::Avro::Schema.parse(%({"type":"record","name":"T","fields":[{"name":"a","type":"int","aliases":["b"]}]}))
    Arrow::Avro::BinaryDecoder.decode(writer, data, reader_schema: reader).should eq({"a" => 1})
    # The first of several aliases that the data has counts.
    reader = Arrow::Avro::Schema.parse(%({"type":"record","name":"T","fields":[{"name":"d","type":"int","aliases":["b","a"]}]}))
    Arrow::Avro::BinaryDecoder.decode(writer, data, reader_schema: reader).should eq({"d" => 2})
  end

  it "ignores decimal logical types that Arrow cannot represent" do
    [%("precision":77,"scale":2), %("precision":3,"scale":7)].each do |attributes|
      bytes = raw_ocf(record_of(%({"type":"bytes","logicalType":"decimal",#{attributes}})), Bytes[2, 0x61])
      read_arrow(bytes) { |batch| batch[0].as(Arrow::BinaryViewArray).raw_bytes(0).should eq(Bytes[0x61]) }
    end
  end

  it "reads decimals stored in more than 16 bytes when the excess is sign extension" do
    type = %({"type":"fixed","name":"F","size":20,"logicalType":"decimal","precision":20,"scale":0})
    payload = Bytes.new(20, 0xff_u8)
    payload[19] = 0xfe_u8
    read_arrow(raw_ocf(record_of(type), payload)) { |batch| batch[0].as(Arrow::Decimal128Array).raw_value(0).should eq(-2_i128) }
    payload[0] = 0x01_u8
    expect_raises(Arrow::Avro::CodecError) { read_arrow(raw_ocf(record_of(type), payload)) { } }
  end

  it "rejects defaults that recurse forever" do
    writer = Arrow::Avro::Schema.parse(%({"type":"record","name":"R","fields":[]}))
    reader = Arrow::Avro::Schema.parse(%({"type":"record","name":"R","fields":[{"name":"f","type":"R","default":{}}]}))
    expect_raises(Arrow::Avro::ResolutionError) { Arrow::Avro::BinaryDecoder.decode(writer, Bytes.empty, reader_schema: reader) }
  end
end

describe "Avro columnar conversion" do
  it "renders nested values as JSON on request" do
    type = %({"type":"map","values":["null","string","double",{"type":"array","items":"int"}]})
    payload = IO::Memory.new
    payload.write(zigzag(3_i64))
    payload.write(Bytes[2, 'a'.ord.to_u8, 2, 4, 'q'.ord.to_u8, '"'.ord.to_u8])
    payload.write(Bytes[2, 'b'.ord.to_u8, 6, 4, 2, 4, 0])
    payload.write(Bytes[2, 'c'.ord.to_u8, 0])
    payload.write(zigzag(0_i64))
    read_arrow(raw_ocf(record_of(type), payload.to_slice), nested_as_json: true) do |batch|
      JSON.parse(batch[0].as(Arrow::Utf8ViewArray)[0].not_nil!).should eq(JSON.parse(%({"a":"q\\"","b":[1,2],"c":null})))
    end
  end

  it "fills every output column when a field is projected twice" do
    bytes = raw_ocf(%({"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}), Bytes[14, 4, 'h'.ord.to_u8, 'i'.ord.to_u8])
    read_arrow(bytes, projection: [1, 0, 1, 0]) do |batch|
      batch[0].as(Arrow::Utf8ViewArray)[0].should eq("hi")
      batch[1].as(Arrow::Int64Array)[0].should eq(7)
      batch[2].as(Arrow::Utf8ViewArray)[0].should eq("hi")
      batch[3].as(Arrow::Int64Array)[0].should eq(7)
    end
  end

  it "scales second timestamps to the unit declared in the schema" do
    type = Arrow::DataType.timestamp(Arrow::TimeUnit::Second, "UTC")
    column = Arrow::Int64Array.from_values([-1_i64, 1_700_000_000_i64], data_type: type)
    bytes = write_batch(Arrow::Field.new("t", type, nullable: false), column)
    read_values(bytes).should eq([{"t" => -1_000_000_i64}, {"t" => 1_700_000_000_000_000_i64}])

    column = Arrow::Int64Array.from_values([Int64::MAX], data_type: type)
    expect_raises(Arrow::Avro::CodecError) { write_batch(Arrow::Field.new("t", type, nullable: false), column) }

    micros = Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")
    column = Arrow::Int64Array.from_values([1_i64], data_type: micros)
    millis = Arrow::Avro::Schema.record("R", [Arrow::Avro::Field.new("t", Arrow::Avro::Schema.timestamp_millis)])
    expect_raises(Arrow::Avro::SchemaError) { write_batch(Arrow::Field.new("t", micros, nullable: false), column, millis) }
  end

  it "refuses values the Avro schema cannot hold instead of writing corrupt data" do
    int64 = Arrow::Field.new("v", Arrow::DataType.int64, nullable: false)
    string = Arrow::Avro::Schema.record("R", [Arrow::Avro::Field.new("v", Arrow::Avro::Schema.string)])
    expect_raises(Arrow::Avro::CodecError) { write_batch(int64, Arrow::Int64Array.from_values([1_i64]), string) }

    int = Arrow::Avro::Schema.record("R", [Arrow::Avro::Field.new("v", Arrow::Avro::Schema.int)])
    expect_raises(Arrow::Avro::CodecError) { write_batch(int64, Arrow::Int64Array.from_values([1_i64 << 40]), int) }

    uint64 = Arrow::Field.new("v", Arrow::DataType.uint64, nullable: false)
    expect_raises(Arrow::Avro::CodecError) { write_batch(uint64, Arrow::UInt64Array.from_values([UInt64::MAX])) }

    duration = Arrow::DataType.duration
    column = Arrow::Int64Array.from_values([0_i64], data_type: duration)
    expect_raises(Arrow::Avro::CodecError) { write_batch(Arrow::Field.new("v", duration, nullable: false), column, string) }

    nullable = Arrow::Field.new("v", Arrow::DataType.int64, nullable: true)
    long = Arrow::Avro::Schema.record("R", [Arrow::Avro::Field.new("v", Arrow::Avro::Schema.long)])
    expect_raises(Arrow::Avro::CodecError) { write_batch(nullable, Arrow::Int64Array.from_nullable([1_i64, nil]), long) }

    fixed = Arrow::Avro::Schema.record("R", [Arrow::Avro::Field.new("v", Arrow::Avro::Schema.fixed("F", 4))])
    binary = Arrow::Field.new("v", Arrow::DataType.binary_view, nullable: false)
    expect_raises(Arrow::Avro::CodecError) { write_batch(binary, Arrow::BinaryViewArray.from_values([Bytes[1, 2]]), fixed) }
  end

  it "keeps the container valid when a record fails to encode" do
    schema = Arrow::Avro::Schema.record("R", [
      Arrow::Avro::Field.new("a", Arrow::Avro::Schema.long),
      Arrow::Avro::Field.new("b", Arrow::Avro::Schema.string),
    ])
    good = Hash(String, Arrow::Avro::Value){"a" => 1_i64, "b" => "x"}
    bad = Hash(String, Arrow::Avro::Value){"a" => 2_i64, "b" => 3_i64}
    io = IO::Memory.new
    Arrow::Avro::OcfWriter.open(io, schema) do |writer|
      writer.append(good)
      expect_raises(Arrow::Avro::CodecError) { writer.append(bad) }
      writer.append(good)
    end
    read_values(io.to_slice).should eq([good, good])
  end
end

# One of its reads fails, those after it work again.
private class FlakyIO < IO
  getter reads = 0

  def initialize(bytes : Bytes, @fail_at : Int32)
    @io = IO::Memory.new(bytes, writable: false)
  end

  def read(slice : Bytes) : Int32
    @reads += 1
    raise IO::Error.new("connection lost") if @reads == @fail_at
    @io.read(slice)
  end

  def write(slice : Bytes) : Nil
    raise IO::Error.new("read-only")
  end

  delegate seek, pos, size, to: @io
end

# Goes on after errors. Returns the number of rows, or `nil` if the stream did not end well.
private def rows_with_retries(stream : Arrow::BatchStream) : Int32?
  rows = 0
  5.times do
    while batch = stream.next_batch
      rows += batch.row_count
      batch.release
    end
    return rows
  rescue IO::Error | Arrow::Error
  end
  nil
ensure
  stream.close
end

# One of its writes fails after half of the bytes, those after it work again.
private class FlakySink < IO
  getter bytes = IO::Memory.new
  getter writes = 0

  def initialize(@fail_at : Int32)
  end

  def write(slice : Bytes) : Nil
    @writes += 1
    if @writes == @fail_at
      @bytes.write(slice[0, slice.size // 2])
      raise IO::Error.new("disk full")
    end
    @bytes.write(slice)
  end

  def read(slice : Bytes) : Int32
    raise IO::Error.new("write-only")
  end
end

describe "Avro files and failing IOs" do
  it "does not go on with later rows after a failed read" do
    pool = Arrow::MemoryPool.new
    schema = Arrow::Avro::Schema.parse(record_of(%("string")))
    io = IO::Memory.new
    Arrow::Avro::OcfWriter.open(io, schema, sync_interval: 200) do |writer|
      60.times { |i| writer.append(Hash(String, Arrow::Avro::Value){"f" => "a text of some length #{i}"}) }
    end
    format = Arrow::Avro::Format.new
    options = Arrow::File::ReadOptions.new(pool: pool)
    flaky = FlakyIO.new(io.to_slice, -1)
    rows_with_retries(format.open_stream(flaky, options)).should eq(60)
    flaky.reads.should be > 5
    (1..flaky.reads).each do |call|
      stream = begin
        format.open_stream(FlakyIO.new(io.to_slice, call), options)
      rescue IO::Error | Arrow::Error
        next
      end
      rows_with_retries(stream).should be_nil
    end
    pool.live_allocations.should eq(0)
  end

  it "writes nothing more after a failed write" do
    schema = Arrow::Avro::Schema.parse(record_of(%("string")))
    write = ->(sink : FlakySink) do
      writer = Arrow::Avro::OcfWriter.new(sink, schema, sync_interval: 200)
      failed = false
      60.times do |i|
        writer.append(Hash(String, Arrow::Avro::Value){"f" => "a text of some length #{i}"})
        failed.should be_false
      rescue ex : IO::Error | Arrow::Error
        failed = true
      end
      written = sink.writes
      begin
        writer.close
      rescue IO::Error | Arrow::Error
      end
      sink.writes.should eq(written) if failed
  rescue IO::Error
      # Not even the header was written.
    end
    whole = FlakySink.new(-1)
    write.call(whole)
    read_values(whole.bytes.to_slice).size.should eq(60)
    (1..whole.writes).each { |call| write.call(FlakySink.new(call)) }
  end
end
