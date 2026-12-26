require "./spec_helper"

private alias Codec = Arrow::Avro::OcfCodec

private COMPRESSED = {Codec::Deflate, Codec::Snappy, Codec::Zstandard, Codec::Bzip2, Codec::Xz}

private TEXT = "hello avro " * 3 + "\0" * 9

# Compressed by the bzip2, xz, and zstd reference libraries.
private REFERENCE = {
  {Codec::Bzip2, "425a68393141592653596d5a862b000009d180420040002244910020003100301b48982434b11058d7acc358d71c7c5dc914e14241b56a18ac"},
  # Two streams in a row.
  {Codec::Bzip2, "425a6839314159265359b6dbe70500000411804000224491002000310c08129a1a68e91a2e6705c21e2ee48a70a1216db7ce0a425a6839314159265359fdd32075000007d1804200400022449100200021a681a68400c2480a274eae29bf177245385090fdd32075"},
  # With each kind of checksum: CRC-32, SHA-256, none, and CRC-64.
  {Codec::Xz, "fd377a585a0000016922de360200210116000000742fe5a3e0002900135d00341949ee8de911895fc6e03ec5bd38080b2000000021cddf3500012b2a94814d8d9042990d010000000001595a"},
  {Codec::Xz, "fd377a585a00000ae1fb0ca10200210116000000742fe5a3e0002900135d00341949ee8de911895fc6e03ec5bd38080b20000000e2dd8c7e1c06edb80701250bd4a7a25265ac7bd4fd13d9700de73c90f3fcd5cc0001472a3fa50544189b4b9a01000000000a595a"},
  {Codec::Xz, "fd377a585a000000ff12d9410200210116000000742fe5a3e0002900135d00341949ee8de911895fc6e03ec5bd38080b200000000001272a98cef82106729e7a010000000000595a"},
  {Codec::Xz, "fd377a585a000004e6d6b4460200210116000000742fe5a3e0002900135d00341949ee8de911895fc6e03ec5bd38080b20000000772210eedd30399a00012f2a904421e91fb6f37d010000000004595a"},
  # With and without the size of the content.
  {Codec::Zstandard, "28b52ffd202ad50000a068656c6c6f206176726f200000000000000000000100568a17"},
  {Codec::Zstandard, "28b52ffd0058d50000a068656c6c6f206176726f200000000000000000000100568a17"},
}

private def samples : Array(Bytes)
  random = Random.new(42)
  [
    Bytes.empty,
    Bytes[7],
    "abc".to_slice,
    Bytes.new(70_000),
    Bytes.new(40_000) { |i| (i % 251).to_u8 },
    random.random_bytes(30_000),
    String.build { |io| 3_000.times { io << %w(avro arrow crystal block codec).sample(random) << random.rand(50) << '\n' } }.to_slice,
    # Runs whose lengths are special to bzip2.
    Bytes.new(2_000) { |i| (i % 300 < 259 ? 1 : i % 300).to_u8! },
  ]
end

describe "Avro block codecs" do
  it "round-trips every kind of input" do
    COMPRESSED.each do |codec|
      samples.each do |sample|
        compressed = codec.compress(sample)
        codec.decompress(compressed).should eq(sample)
      end
      # Repetitive input shrinks.
      codec.compress(Bytes.new(70_000)).size.should be < 4_000
      Codec.from_avro_name(codec.avro_name).should eq(codec)
    end
  end

  it "reads what the reference libraries wrote" do
    REFERENCE.each { |codec, hex| codec.decompress(hex.hexbytes).should eq(TEXT.to_slice) }
  end

  it "fills a block to the limit" do
    data = Bytes.new(1_000) { |i| (i % 7).to_u8 }
    COMPRESSED.each do |codec|
      compressed = codec.compress(data)
      codec.decompress(compressed, 1_000).should eq(data)
      expect_raises(Arrow::Avro::CodecError) { codec.decompress(compressed, 999) }
    end
    # A frame of one stored block that does not say its size, and an empty last one.
    frame = IO::Memory.new
    frame.write(Bytes[0x28, 0xb5, 0x2f, 0xfd, 0, 0x58, 0x40, 0x1f, 0])
    frame.write(data)
    frame.write(Bytes[1, 0, 0])
    Codec::Zstandard.decompress(frame.to_slice, 1_000).should eq(data)
    expect_raises(Arrow::Avro::CodecError, "larger than 999") { Codec::Zstandard.decompress(frame.to_slice, 999) }
  end

  it "rejects truncated and altered blocks" do
    {Codec::Snappy, Codec::Bzip2, Codec::Xz}.each do |codec|
      block = codec.compress(TEXT.to_slice)
      block.size.times do |size|
        expect_raises(Arrow::Avro::CodecError) { codec.decompress(block[0, size]) }
      end
      # All three have checksums, so that any change is noticed.
      block.size.times do |i|
        altered = block.dup
        altered[i] ^= 0x10
        result = begin
          codec.decompress(altered)
        rescue Arrow::Avro::CodecError
          nil
        end
        result.should be_nil unless result == TEXT.to_slice
      end
    end
    {Codec::Deflate, Codec::Zstandard}.each do |codec|
      block = codec.compress(TEXT.to_slice)
      block.size.times do |size|
        expect_raises(Arrow::Avro::CodecError) { codec.decompress(block[0, size]) }
      end
    end
  end

  # Written by Avro for Java 1.12, whose blocks other than null are compressed by
  # zlib, snappy, zstd, commons-compress, and xz-java.
  it "reads files of every codec" do
    expected = nil
    {Codec::Null, *COMPRESSED}.each do |codec|
      io = IO::Memory.new(File.read("#{__DIR__}/fixtures/java_#{codec.avro_name}.avro"))
      reader = Arrow::Avro::OcfReader.new(io)
      reader.codec.should eq(codec)
      rows = reader.read_all
      rows.size.should eq(40)
      rows.should eq(expected ||= rows)

      # Appending and reading blocks repeatedly reuses the state of the codec.
      copy = IO::Memory.new
      Arrow::Avro::OcfWriter.open(copy, reader.schema, codec: codec, sync_interval: 500) { |writer| rows.each { |row| writer.append(row) } }
      Arrow::Avro::OcfReader.new(IO::Memory.new(copy.to_slice)).read_all.should eq(rows)
    end
  end

  it "compresses with the level asked for" do
    text = String.build { |io| 4000.times { |i| io << (i * i % 9973 % 257) << ',' } }
    {Codec::Deflate, Codec::Zstandard}.each do |codec|
      levels = codec.levels || raise "no levels"
      sizes = {levels.begin, nil, levels.end}.map do |level|
        copy = IO::Memory.new
        Arrow::Avro::OcfWriter.open(copy, Arrow::Avro::Schema.string, codec: codec, compression_level: level) { |writer| writer.append(text) }
        Arrow::Avro::OcfReader.new(IO::Memory.new(copy.to_slice)).read_all.should eq([text])
        copy.size
      end
      sizes[2].should be < sizes[0]
      sizes[2].should be < sizes[1]

      expect_raises(ArgumentError, "Compression level #{levels.end + 1} of the Avro codec #{codec.avro_name}") do
        Arrow::Avro::OcfWriter.new(IO::Memory.new, Arrow::Avro::Schema.string, codec: codec, compression_level: levels.end + 1)
      end
    end

    options = Arrow::Avro::WriterOptions.new(codec: Codec::Snappy, compression_level: 1)
    schema = Arrow::Schema.new([Arrow::Field.new("a", Arrow::DataType.int32)])
    expect_raises(ArgumentError, "The Avro codec snappy has no compression levels") do
      Arrow::Avro::Format.new(options).write_batches(IO::Memory.new, schema, [] of Arrow::RecordBatch)
    end
  end

  it "reads files of Avro 1.2" do
    bytes = File.read("#{__DIR__}/fixtures/avro_1_2.avro").to_slice
    rows = Arrow::Avro::OcfReader.new(IO::Memory.new(bytes)).read_all
    rows.size.should eq(100)
    rows[0].should eq({"stringField" => "corftfdfvxvhyrxrktjjrfja", "longField" => 6607288596706747066_i64})
    format = Arrow::Avro::Format.new
    format.read_metadata(IO::Memory.new(bytes)).row_count.should eq(100)
    batches = format.read_all(IO::Memory.new(bytes), Arrow::File::ReadOptions.new)
    batches.sum(&.row_count).should eq(100)
    batches.each(&.release)

    {0, 4, 19, 40, bytes.size - 5, bytes.size - 1}.each do |size|
      expect_raises(Arrow::Avro::Error) { Arrow::Avro::OcfReader.new(IO::Memory.new(bytes[0, size])).read_all }
    end
  end
end
