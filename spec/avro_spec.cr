require "http/server"
require "./spec_helper"

alias AV = Querious::Avro
alias C = Querious::Columnar

describe Querious::Avro do
  describe "Schema parsing and serialization" do
    it "parses and round-trips all primitive, complex, named, and logical types" do
      json = <<-JSON
      {
        "type": "record",
        "name": "Event",
        "namespace": "com.querious.events",
        "doc": "Full-featured event schema",
        "aliases": ["com.querious.LegacyEvent"],
        "fields": [
          {"name": "id", "type": "long"},
          {"name": "active", "type": "boolean", "default": true},
          {"name": "score", "type": "float"},
          {"name": "latency", "type": "double"},
          {"name": "tag", "type": ["null", "string"], "default": null},
          {"name": "raw", "type": "bytes"},
          {"name": "md5", "type": {"type": "fixed", "name": "MD5", "size": 16}},
          {"name": "level", "type": {"type": "enum", "name": "Level", "symbols": ["INFO", "WARN", "ERROR"], "default": "INFO"}},
          {"name": "tags", "type": {"type": "array", "items": "string"}},
          {"name": "attrs", "type": {"type": "map", "values": "int"}},
          {"name": "choice", "type": ["null", "int", "string", "MD5"]},
          {"name": "event_date", "type": {"type": "int", "logicalType": "date"}},
          {"name": "ts_ms", "type": {"type": "long", "logicalType": "timestamp-millis"}},
          {"name": "ts_us", "type": {"type": "long", "logicalType": "timestamp-micros"}},
          {"name": "req_id", "type": {"type": "string", "logicalType": "uuid"}},
          {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 12, "scale": 2}}
        ]
      }
      JSON

      schema = AV::Schema.parse(json)
      schema.kind.should eq(AV::TypeKind::Record)
      schema.fullname.should eq("com.querious.events.Event")
      schema.fields.size.should eq(16)
      schema.field("md5").not_nil!.schema.fixed_size.should eq(16)
      schema.field("level").not_nil!.schema.symbols.should eq(["INFO", "WARN", "ERROR"])
      schema.field("choice").not_nil!.schema.branches.size.should eq(4)
      schema.field("choice").not_nil!.schema.branches[3].kind.should eq(AV::TypeKind::Fixed)
      schema.field("event_date").not_nil!.schema.logical_type.should eq("date")
      schema.field("ts_ms").not_nil!.schema.logical_type.should eq("timestamp-millis")
      schema.field("ts_us").not_nil!.schema.logical_type.should eq("timestamp-micros")
      schema.field("req_id").not_nil!.schema.logical_type.should eq("uuid")
      amt_s = schema.field("amount").not_nil!.schema
      amt_s.logical_type.should eq("decimal")
      amt_s.precision.should eq(12)
      amt_s.scale.should eq(2)

      reparsed = AV::Schema.parse(schema.to_json)
      reparsed.should eq(schema)
    end
  end

  describe "Binary codec" do
    it "encodes and decodes zigzag ints and longs across extreme values" do
      int_vals = [0_i32, -1_i32, 1_i32, -2_i32, 2_i32, 63_i32, -64_i32, 64_i32, -65_i32, Int32::MIN, Int32::MAX]
      int_vals.each do |v|
        bytes = AV::BinaryEncoder.encode(AV::Schema.int, v)
        AV::BinaryDecoder.decode(AV::Schema.int, bytes).should eq(v)
      end

      # Spec exact zigzag encoding checks: 0 -> [0x00], -1 -> [0x01], 1 -> [0x02], -2 -> [0x03]
      AV::BinaryEncoder.encode(AV::Schema.int, 0_i32).should eq(Bytes[0x00])
      AV::BinaryEncoder.encode(AV::Schema.int, -1_i32).should eq(Bytes[0x01])
      AV::BinaryEncoder.encode(AV::Schema.int, 1_i32).should eq(Bytes[0x02])
      AV::BinaryEncoder.encode(AV::Schema.int, -2_i32).should eq(Bytes[0x03])

      long_vals = [0_i64, -1_i64, 1_i64, -1_000_000_000_000_i64, 1_000_000_000_000_i64, Int64::MIN, Int64::MAX]
      long_vals.each do |v|
        bytes = AV::BinaryEncoder.encode(AV::Schema.long, v)
        AV::BinaryDecoder.decode(AV::Schema.long, bytes).should eq(v)
      end
    end

    it "round-trips all primitive, complex, and multi-branch union types" do
      schema = AV::Schema.record("User", [
        AV::Field.new("id", AV::Schema.long),
        AV::Field.new("ok", AV::Schema.boolean),
        AV::Field.new("f32", AV::Schema.float),
        AV::Field.new("f64", AV::Schema.double),
        AV::Field.new("name", AV::Schema.string),
        AV::Field.new("raw", AV::Schema.bytes),
        AV::Field.new("hash", AV::Schema.fixed("Hash4", 4)),
        AV::Field.new("role", AV::Schema.enum("Role", ["ADMIN", "USER", "GUEST"])),
        AV::Field.new("nums", AV::Schema.array(AV::Schema.int)),
        AV::Field.new("meta", AV::Schema.map(AV::Schema.string)),
        AV::Field.new("opt", AV::Schema.union([AV::Schema.null, AV::Schema.int, AV::Schema.string])),
      ])

      rec = Hash(String, AV::Value){
        "id"   => 42_i64,
        "ok"   => true,
        "f32"  => 3.5_f32,
        "f64"  => -123.456789_f64,
        "name" => "Alice 🚀",
        "raw"  => Bytes[1, 2, 3, 255],
        "hash" => Bytes[0xDE, 0xAD, 0xBE, 0xEF],
        "role" => "USER",
        "nums" => [10_i32, -20_i32, 30_i32] of AV::Value,
        "meta" => Hash(String, AV::Value){"env" => "prod", "region" => "us-east"},
        "opt"  => "multi-branch-str",
      }

      encoded = AV::BinaryEncoder.encode(schema, rec)
      decoded = AV::BinaryDecoder.decode(schema, encoded).as(Hash(String, AV::Value))
      decoded["id"].should eq(42_i64)
      decoded["ok"].should eq(true)
      decoded["f32"].should eq(3.5_f32)
      decoded["f64"].should eq(-123.456789_f64)
      decoded["name"].should eq("Alice 🚀")
      decoded["raw"].should eq(Bytes[1, 2, 3, 255])
      decoded["hash"].should eq(Bytes[0xDE, 0xAD, 0xBE, 0xEF])
      decoded["role"].should eq("USER")
      decoded["nums"].should eq([10_i32, -20_i32, 30_i32] of AV::Value)
      decoded["meta"].should eq(Hash(String, AV::Value){"env" => "prod", "region" => "us-east"})
      decoded["opt"].should eq("multi-branch-str")
    end

    it "decodes and skips arrays and maps with negative block counts and byte sizes" do
      arr_schema = AV::Schema.array(AV::Schema.string)
      map_schema = AV::Schema.map(AV::Schema.long)
      rec_schema = AV::Schema.record("BlockFramed", [
        AV::Field.new("items", arr_schema),
        AV::Field.new("counts", map_schema),
        AV::Field.new("tail", AV::Schema.int),
      ])

      rec = Hash(String, AV::Value){
        "items"  => ["alpha", "beta", "gamma"] of AV::Value,
        "counts" => Hash(String, AV::Value){"a" => 100_i64, "b" => 200_i64},
        "tail"   => 999_i32,
      }

      # include_block_size: true writes negative block counts followed by zigzag byte sizes
      encoded = AV::BinaryEncoder.encode(rec_schema, rec, include_block_size: true)

      # Verify negative block count was written (first varint for -3 is zigzag(-3) = 5)
      encoded[0].should eq(5_u8)

      decoded = AV::BinaryDecoder.decode(rec_schema, encoded).as(Hash(String, AV::Value))
      decoded["items"].should eq(["alpha", "beta", "gamma"] of AV::Value)
      decoded["counts"].should eq(Hash(String, AV::Value){"a" => 100_i64, "b" => 200_i64})
      decoded["tail"].should eq(999_i32)

      # Verify skip() jumps directly over negative-count blocks and lands on tail
      io = IO::Memory.new(encoded, writable: false)
      AV::BinaryDecoder.skip(io, arr_schema)
      AV::BinaryDecoder.skip(io, map_schema)
      AV::BinaryDecoder.read_zigzag_int(io).should eq(999_i32)
    end

    it "round-trips logical types: date, timestamp-millis, timestamp-micros, uuid, decimal" do
      d_time = Time.utc(2026, 7, 15)
      days = AV::LogicalTypes.encode_date(d_time)
      AV::LogicalTypes.decode_date(days).should eq(d_time)

      t_ms = Time.utc(2026, 7, 15, 12, 34, 56, nanosecond: 789_000_000)
      ms = AV::LogicalTypes.encode_timestamp_millis(t_ms)
      AV::LogicalTypes.decode_timestamp_millis(ms).should eq(t_ms)

      t_us = Time.utc(2026, 7, 15, 12, 34, 56, nanosecond: 789_123_000)
      us = AV::LogicalTypes.encode_timestamp_micros(t_us)
      AV::LogicalTypes.decode_timestamp_micros(us).should eq(t_us)

      [0_i128, 1_i128, -1_i128, 12345678901234567890_i128, -98765432109876543210_i128].each do |dec|
        b = AV::LogicalTypes.encode_decimal(dec)
        AV::LogicalTypes.decode_decimal(b).should eq(dec)
        fb = AV::LogicalTypes.encode_decimal(dec, fixed_size: 16)
        fb.size.should eq(16)
        AV::LogicalTypes.decode_decimal(fb).should eq(dec)
      end
    end
  end

  describe "Schema evolution and resolution" do
    it "resolves defaults, skipped extra fields, aliases, promotions, unions, and enums" do
      writer_schema = AV::Schema.parse(<<-JSON)
      {
        "type": "record",
        "name": "OrderV1",
        "namespace": "shop",
        "fields": [
          {"name": "order_id", "type": "int"},
          {"name": "legacy_drop", "type": {"type": "array", "items": "string"}},
          {"name": "price", "type": "float"},
          {"name": "qty", "type": "int"},
          {"name": "note", "type": "string"},
          {"name": "payload", "type": "bytes"},
          {"name": "old_customer", "type": "string"},
          {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "PENDING", "ARCHIVED"]}}
        ]
      }
      JSON

      reader_schema = AV::Schema.parse(<<-JSON)
      {
        "type": "record",
        "name": "OrderV2",
        "namespace": "shop",
        "aliases": ["OrderV1"],
        "fields": [
          {"name": "order_id", "type": "long"},
          {"name": "price", "type": "double"},
          {"name": "qty", "type": "double"},
          {"name": "note", "type": "bytes"},
          {"name": "payload", "type": "string"},
          {"name": "customer", "type": ["null", "string"], "aliases": ["old_customer"], "default": null},
          {"name": "currency", "type": "string", "default": "USD"},
          {"name": "discount", "type": ["null", "double"], "default": null},
          {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "PENDING", "UNKNOWN"], "default": "UNKNOWN"}}
        ]
      }
      JSON

      w_rec = Hash(String, AV::Value){
        "order_id"     => 77_i32,
        "legacy_drop"  => ["drop1", "drop2"] of AV::Value,
        "price"        => 19.5_f32,
        "qty"          => 3_i32,
        "note"         => "rush",
        "payload"      => "hello".to_slice,
        "old_customer" => "cust-9",
        "status"       => "ARCHIVED",
      }

      raw = AV::BinaryEncoder.encode(writer_schema, w_rec)
      resolved = AV::BinaryDecoder.decode(writer_schema, raw, reader_schema: reader_schema).as(Hash(String, AV::Value))

      resolved["order_id"].should eq(77_i64)
      resolved["price"].should eq(19.5_f64)
      resolved["qty"].should eq(3.0_f64)
      resolved["note"].should eq("rush".to_slice)
      resolved["payload"].should eq("hello")
      resolved["customer"].should eq("cust-9")
      resolved["currency"].should eq("USD")
      resolved["discount"].should be_nil
      resolved["status"].should eq("UNKNOWN")
      resolved.has_key?("legacy_drop").should be_false
    end
  end

  describe "OCF container reader/writer" do
    [AV::OcfCodec::Null, AV::OcfCodec::Deflate, AV::OcfCodec::Snappy].each do |codec|
      it "round-trips multi-block OCF files using #{codec} codec" do
        schema = AV::Schema.record("Metric", [
          AV::Field.new("ts", AV::Schema.timestamp_micros),
          AV::Field.new("host", AV::Schema.string),
          AV::Field.new("val", AV::Schema.double),
        ])

        io = IO::Memory.new
        meta = {"app.version" => "2.1.0".as(String | Bytes)}
        written = AV::OcfWriter.open(io, schema, codec: codec, metadata: meta, sync_interval: 256) do |w|
          50.times do |i|
            w.append(Hash(String, AV::Value){
              "ts"   => 1_700_000_000_000_000_i64 + i.to_i64 * 1000_i64,
              "host" => "node-#{i % 5}",
              "val"  => i * 1.25,
            })
          end
        end
        written.should eq(50_i64)

        bytes = io.to_slice
        bytes[0, 4].should eq(AV::OCF_MAGIC)

        reader = AV::OcfReader.new(IO::Memory.new(bytes, writable: false))
        reader.codec.should eq(codec)
        reader.metadata_string("app.version").should eq("2.1.0")
        rows = reader.read_all
        rows.size.should eq(50)
        rows[0].as(Hash(String, AV::Value))["host"].should eq("node-0")
        rows[49].as(Hash(String, AV::Value))["val"].should eq(49 * 1.25)
      end
    end

    it "validates Snappy IEEE CRC32 checksums and rejects corrupted blocks" do
      # Standard IEEE CRC32 check vector: "123456789" -> 0xCBF43926
      check_block = AV::SnappyCodec.compress_avro_block("123456789".to_slice)
      IO::ByteFormat::BigEndian.decode(UInt32, check_block[check_block.size - 4, 4]).should eq(0xCBF43926_u32)

      payload = ("querious-avro-snappy-checksum-test-" * 20).to_slice
      block = AV::SnappyCodec.compress_avro_block(payload)
      expected_crc = Digest::CRC32.checksum(payload)
      actual_crc = IO::ByteFormat::BigEndian.decode(UInt32, block[block.size - 4, 4])
      actual_crc.should eq(expected_crc)

      AV::SnappyCodec.decompress_avro_block(block).should eq(payload)

      corrupted = block.dup
      corrupted[corrupted.size - 1] ^= 0xFF_u8
      expect_raises(AV::CodecError, /CRC32 mismatch/) do
        AV::SnappyCodec.decompress_avro_block(corrupted)
      end

      # Edge cases for pointer-based Snappy block codec (empty, offset=1 memset, overlap, long match, random)
      [
        Bytes.empty,
        "x".to_slice,
        ("Z" * 4096).to_slice,
        ("xy" * 2048).to_slice,
        ("xyz" * 1500).to_slice,
        ("abcdefgh" * 1000).to_slice,
        Bytes.new(8192) { |i| ((i.to_u32 &* 2654435761_u32) >> 24).to_u8 },
      ].each do |sample|
        blk = AV::SnappyCodec.compress_avro_block(sample)
        AV::SnappyCodec.decompress_avro_block(blk).should eq(sample)
      end
    end
  end

  describe "Confluent Schema Registry wire format" do
    it "encodes and decodes 0x00 + big-endian schema ID wire messages with InMemorySchemaRegistryClient" do
      client = AV::InMemorySchemaRegistryClient.new
      v1 = AV::Schema.record("Click", [
        AV::Field.new("user_id", AV::Schema.int),
        AV::Field.new("url", AV::Schema.string),
      ])
      v2 = AV::Schema.record("Click", [
        AV::Field.new("user_id", AV::Schema.long),
        AV::Field.new("url", AV::Schema.string),
        AV::Field.new("source", AV::Schema.string, default: JSON::Any.new("web"), has_default: true),
      ])

      wire = AV::WireCodec.encode_for_subject(client, "clicks-value", v1, Hash(String, AV::Value){
        "user_id" => 101_i32,
        "url"     => "/pricing",
      })

      wire[0].should eq(0x00_u8)
      IO::ByteFormat::BigEndian.decode(Int32, wire[1, 4]).should eq(1_i32)

      sid, val = AV::WireCodec.decode(wire, client, reader_schema: v2)
      sid.should eq(1)
      rec = val.as(Hash(String, AV::Value))
      rec["user_id"].should eq(101_i64)
      rec["url"].should eq("/pricing")
      rec["source"].should eq("web")
    end

    it "communicates over HTTP REST with HttpSchemaRegistryClient" do
      backing = AV::InMemorySchemaRegistryClient.new
      server = HTTP::Server.new do |ctx|
        path = ctx.request.path
        if ctx.request.method == "POST" && path =~ %r{\A/subjects/([^/]+)/versions\z}
          subject = $1
          body = JSON.parse(ctx.request.body.not_nil!.gets_to_end)
          schema = AV::Schema.parse(body["schema"].as_s)
          id = backing.register_schema(subject, schema)
          ctx.response.content_type = "application/vnd.schemaregistry.v1+json"
          ctx.response.print({"id" => id}.to_json)
        elsif ctx.request.method == "GET" && path =~ %r{\A/schemas/ids/(\d+)\z}
          id = $1.to_i
          schema = backing.get_schema_by_id(id)
          ctx.response.content_type = "application/vnd.schemaregistry.v1+json"
          ctx.response.print({"schema" => schema.to_json}.to_json)
        elsif ctx.request.method == "GET" && path =~ %r{\A/subjects/([^/]+)/versions/latest\z}
          subject = $1
          id, schema = backing.get_latest_schema(subject)
          ctx.response.content_type = "application/vnd.schemaregistry.v1+json"
          ctx.response.print({"id" => id, "schema" => schema.to_json}.to_json)
        else
          ctx.response.status = HTTP::Status::NOT_FOUND
        end
      end

      addr = server.bind_tcp("127.0.0.1", 0)
      spawn { server.listen }

      begin
        http_client = AV::HttpSchemaRegistryClient.new("http://127.0.0.1:#{addr.port}")
        schema = AV::Schema.record("Ping", [AV::Field.new("seq", AV::Schema.int)])
        wire = AV::WireCodec.encode_for_subject(http_client, "ping-value", schema, Hash(String, AV::Value){"seq" => 7_i32})

        fresh_client = AV::HttpSchemaRegistryClient.new("http://127.0.0.1:#{addr.port}")
        sid, val = AV::WireCodec.decode(wire, fresh_client)
        sid.should eq(1)
        val.as(Hash(String, AV::Value))["seq"].should eq(7_i32)

        latest_id, latest_schema = fresh_client.get_latest_schema("ping-value")
        latest_id.should eq(1)
        latest_schema.should eq(schema)
      ensure
        server.close
      end
    end
  end

  describe "Arrow RecordBatch conversion and AvroTableProvider" do
    it "round-trips Arrow RecordBatch with all types, nulls, projection pushdown, and zero MemoryPool leaks" do
      pool = C::MemoryPool.new
      begin
        schema = C::Schema.new([
          C::Field.new("id", C::DataType.int64, nullable: false),
          C::Field.new("cnt", C::DataType.int32, nullable: true),
          C::Field.new("ratio", C::DataType.float32, nullable: true),
          C::Field.new("amount", C::DataType.float64, nullable: true),
          C::Field.new("flag", C::DataType.boolean, nullable: true),
          C::Field.new("name", C::DataType.utf8_view, nullable: true),
          C::Field.new("blob", C::DataType.binary_view, nullable: true),
          C::Field.new("day", C::DataType.date32, nullable: true),
          C::Field.new("ts", C::DataType.timestamp(C::TimeUnit::Microsecond, "UTC"), nullable: false),
          C::Field.new("price", C::DataType.decimal128(10, 2), nullable: true),
        ])

        n = 64
        batch = C::RecordBatch.new(schema, [
          C::Int64Array.from_values((0...n).map(&.to_i64), pool: pool).as(C::ColumnArray),
          C::Int32Array.from_nullable((0...n).map { |i| i % 4 == 0 ? nil : i * 10 }, pool: pool).as(C::ColumnArray),
          C::Float32Array.from_nullable((0...n).map { |i| i % 5 == 0 ? nil : i.to_f32 * 0.5_f32 }, pool: pool).as(C::ColumnArray),
          C::Float64Array.from_nullable((0...n).map { |i| i % 7 == 0 ? nil : i.to_f64 * 1.25 }, pool: pool).as(C::ColumnArray),
          C::BooleanArray.from_nullable((0...n).map { |i| i % 6 == 0 ? nil : i.even? }, pool: pool).as(C::ColumnArray),
          C::Utf8ViewArray.from_nullable((0...n).map { |i| i % 8 == 0 ? nil : "item-number-#{i}-long-value" }, pool: pool).as(C::ColumnArray),
          C::BinaryViewArray.from_nullable((0...n).map { |i| i % 9 == 0 ? nil : Bytes[i.to_u8, (i &+ 1).to_u8, 0xAA_u8] }, pool: pool).as(C::ColumnArray),
          C::Int32Array.from_nullable((0...n).map { |i| i % 10 == 0 ? nil : 19_000 + i }, pool: pool, data_type: C::DataType.date32).as(C::ColumnArray),
          C::Int64Array.from_values((0...n).map { |i| 1_700_000_000_000_000_i64 + i.to_i64 * 1_000_i64 }, pool: pool, data_type: schema[8].data_type).as(C::ColumnArray),
          C::Decimal128Array.from_nullable((0...n).map { |i| i % 11 == 0 ? nil : (i.to_i128 * 100_i128 + 25_i128) }, precision: 10, scale: 2, pool: pool).as(C::ColumnArray),
        ])

        ocf_bytes = begin
          AV::AvroWriter.write_batches([batch], schema, codec: AV::OcfCodec::Snappy, block_rows: 20)
        ensure
          batch.release
        end

        # Full read
        reader = AV::AvroBatchReader.new(IO::Memory.new(ocf_bytes, writable: false), pool: pool, batch_size: 30)
        out_batches = reader.read_all
        begin
          out_batches.sum(&.row_count).should eq(n)
          b0 = out_batches[0]
          b0.column_count.should eq(10)
          b0[0].as(C::Int64Array)[5].should eq(5_i64)
          b0[1].as(C::Int32Array)[0].should be_nil
          b0[1].as(C::Int32Array)[1].should eq(10)
          b0[2].as(C::Float32Array)[0].should be_nil
          b0[2].as(C::Float32Array)[1].should eq(0.5_f32)
          b0[3].as(C::Float64Array)[0].should be_nil
          b0[3].as(C::Float64Array)[1].should eq(1.25_f64)
          b0[4].as(C::BooleanArray)[0].should be_nil
          b0[4].as(C::BooleanArray)[1].should eq(false)
          b0[4].as(C::BooleanArray)[2].should eq(true)
          b0[5].as(C::Utf8ViewArray)[1].should eq("item-number-1-long-value")
          b0[6].as(C::BinaryViewArray)[1].should eq(Bytes[1_u8, 2_u8, 0xAA_u8])
          b0[7].as(C::Int32Array)[1].should eq(19_001)
          b0[8].as(C::Int64Array)[1].should eq(1_700_000_000_001_000_i64)
          b0[9].as(C::Decimal128Array)[1].should eq(125_i128)
        ensure
          out_batches.each(&.release)
        end

        # Projection pushdown (only columns 0 and 5, skipping all others)
        proj_reader = AV::AvroBatchReader.new(IO::Memory.new(ocf_bytes, writable: false), pool: pool, projection: [0, 5])
        proj_batches = proj_reader.read_all
        begin
          proj_batches.sum(&.row_count).should eq(n)
          pb = proj_batches[0]
          pb.schema.column_names.should eq(["id", "name"])
          pb[0].as(C::Int64Array)[12].should eq(12_i64)
          pb[1].as(C::Utf8ViewArray)[12].should eq("item-number-12-long-value")
          pb[1].as(C::Utf8ViewArray)[8].should be_nil
        ensure
          proj_batches.each(&.release)
        end

        pool.used_bytes.should eq(0_i64)
        pool.live_allocations.should eq(0_i64)
      ensure
        pool.trim_cache
      end
    end

    it "queries single files and directory prefixes via AvroTableProvider and Session#sql" do
      pool = C::MemoryPool.new
      begin
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        store = ObjectStore::MemoryObjectStore.new

        schema = C::Schema.new([
          C::Field.new("id", C::DataType.int64, nullable: false),
          C::Field.new("region", C::DataType.utf8_view, nullable: false),
          C::Field.new("amount", C::DataType.float64, nullable: false),
        ])

        b1 = C::RecordBatch.new(schema, [
          C::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool).as(C::ColumnArray),
          C::Utf8ViewArray.from_values(["us", "eu", "us"], pool: pool).as(C::ColumnArray),
          C::Float64Array.from_values([10.0, 20.0, 30.0], pool: pool).as(C::ColumnArray),
        ])
        b2 = C::RecordBatch.new(schema, [
          C::Int64Array.from_values([4_i64, 5_i64], pool: pool).as(C::ColumnArray),
          C::Utf8ViewArray.from_values(["eu", "us"], pool: pool).as(C::ColumnArray),
          C::Float64Array.from_values([40.0, 50.0], pool: pool).as(C::ColumnArray),
        ])

        begin
          AV::AvroWriter.write_to_store(store, "sales/part-000.avro", [b1], schema, codec: AV::OcfCodec::Deflate)
          AV::AvroWriter.write_to_store(store, "sales/part-001.avro", [b2], schema, codec: AV::OcfCodec::Snappy)
        ensure
          b1.release
          b2.release
        end

        # Directory prefix table
        dir_tbl = AV::AvroTableProvider.new(store, "sales")
        dir_tbl.files.size.should eq(2)
        session.register_table("sales", dir_tbl)

        res = session.collect(session.sql("SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM sales GROUP BY region ORDER BY region"))
        begin
          rows = [] of {String, Float64, Int64}
          res.each do |rb|
            rb.row_count.times do |i|
              rows << {rb[0].as(C::Utf8ViewArray)[i].not_nil!, rb[1].as(C::Float64Array)[i].not_nil!, rb[2].as(C::Int64Array)[i].not_nil!}
            end
          end
          rows.should eq([{"eu", 60.0, 2_i64}, {"us", 90.0, 3_i64}])
        ensure
          res.each(&.release)
        end

        # Single file + Session#write_avro / register_avro round-trip
        written = session.write_avro(session.sql("SELECT id, amount FROM sales WHERE region = 'us' ORDER BY id"), "mem://us_sales.avro", codec: AV::OcfCodec::Snappy)
        written.should eq(3_i64)
        session.register_avro("us_sales", "mem://us_sales.avro")

        res2 = session.collect(session.sql("SELECT id, amount FROM us_sales WHERE amount >= 30.0 ORDER BY id LIMIT 2"))
        begin
          ids = [] of Int64
          res2.each do |rb|
            rb.row_count.times { |i| ids << rb[0].as(C::Int64Array)[i].not_nil! }
          end
          ids.should eq([3_i64, 5_i64])
        ensure
          res2.each(&.release)
        end

        pool.used_bytes.should eq(0_i64)
        pool.live_allocations.should eq(0_i64)
      ensure
        pool.trim_cache
      end
    end
  end

  describe "Apache Iceberg v2 binary Avro manifests" do
    it "round-trips Iceberg v2 manifest_list (manifest_file) Avro OCF files" do
      entries = [
        AV::IcebergManifestListEntry.new(
          manifest_path: "s3://warehouse/db/tbl/metadata/snap-1-m0.avro",
          manifest_length: 8192_i64,
          partition_spec_id: 0_i32,
          content: AV::IcebergManifestListEntry::CONTENT_DATA,
          sequence_number: 5_i64,
          min_sequence_number: 1_i64,
          added_snapshot_id: 987654321_i64,
          added_files_count: 12_i32,
          existing_files_count: 4_i32,
          deleted_files_count: 1_i32,
          added_rows_count: 120_000_i64,
          existing_rows_count: 40_000_i64,
          deleted_rows_count: 500_i64,
        ),
        AV::IcebergManifestListEntry.new(
          manifest_path: "s3://warehouse/db/tbl/metadata/snap-1-d0.avro",
          manifest_length: 2048_i64,
          partition_spec_id: 0_i32,
          content: AV::IcebergManifestListEntry::CONTENT_DELETES,
          sequence_number: 5_i64,
          min_sequence_number: 5_i64,
          added_snapshot_id: 987654321_i64,
          added_files_count: 2_i32,
          existing_files_count: 0_i32,
          deleted_files_count: 0_i32,
          added_rows_count: 150_i64,
          existing_rows_count: 0_i64,
          deleted_rows_count: 0_i64,
        ),
      ]

      ocf_bytes = AV::IcebergManifestListCodec.encode(entries, snapshot_id: 987654321_i64, sequence_number: 5_i64)
      ocf_bytes[0, 4].should eq(AV::OCF_MAGIC)

      ocf = AV::OcfReader.new(IO::Memory.new(ocf_bytes, writable: false))
      ocf.metadata_string("format-version").should eq("2")
      ocf.metadata_string("snapshot-id").should eq("987654321")

      decoded = AV::IcebergManifestListCodec.decode(ocf_bytes)
      decoded.should eq(entries)
    end

    it "round-trips Iceberg v2 manifest (manifest_entry) Avro OCF files with bounds and null counts" do
      lb_id = Bytes.new(8)
      IO::ByteFormat::LittleEndian.encode(100_i64, lb_id)
      ub_id = Bytes.new(8)
      IO::ByteFormat::LittleEndian.encode(999_i64, ub_id)

      entries = [
        AV::IcebergManifestEntry.new(
          status: AV::IcebergManifestEntry::STATUS_ADDED,
          snapshot_id: 42_i64,
          sequence_number: 7_i64,
          file_sequence_number: 7_i64,
          data_file: AV::IcebergDataFile.new(
            content: AV::IcebergDataFile::CONTENT_DATA,
            file_path: "s3://warehouse/db/tbl/data/00000-0-part.parquet",
            file_format: "PARQUET",
            record_count: 50_000_i64,
            file_size_in_bytes: 1_048_576_i64,
            lower_bounds: {1 => lb_id, 2 => "alpha".to_slice},
            upper_bounds: {1 => ub_id, 2 => "omega".to_slice},
            null_value_counts: {1 => 0_i64, 2 => 17_i64},
          ),
        ),
        AV::IcebergManifestEntry.new(
          status: AV::IcebergManifestEntry::STATUS_DELETED,
          snapshot_id: 42_i64,
          sequence_number: nil,
          file_sequence_number: nil,
          data_file: AV::IcebergDataFile.new(
            content: AV::IcebergDataFile::CONTENT_DATA,
            file_path: "s3://warehouse/db/tbl/data/old-part.orc",
            file_format: "ORC",
            record_count: 1_000_i64,
            file_size_in_bytes: 65_536_i64,
          ),
        ),
      ]

      ocf_bytes = AV::IcebergManifestCodec.encode(entries, codec: AV::OcfCodec::Deflate)
      ocf_bytes[0, 4].should eq(AV::OCF_MAGIC)

      decoded = AV::IcebergManifestCodec.decode(ocf_bytes)
      decoded.size.should eq(2)
      decoded[0].status.should eq(AV::IcebergManifestEntry::STATUS_ADDED)
      decoded[0].snapshot_id.should eq(42_i64)
      decoded[0].sequence_number.should eq(7_i64)
      decoded[0].data_file.file_path.should eq("s3://warehouse/db/tbl/data/00000-0-part.parquet")
      decoded[0].data_file.file_format.should eq("PARQUET")
      decoded[0].data_file.record_count.should eq(50_000_i64)
      decoded[0].data_file.file_size_in_bytes.should eq(1_048_576_i64)
      decoded[0].data_file.lower_bounds.not_nil![1].should eq(lb_id)
      decoded[0].data_file.upper_bounds.not_nil![2].should eq("omega".to_slice)
      decoded[0].data_file.null_value_counts.not_nil![2].should eq(17_i64)

      decoded[1].status.should eq(AV::IcebergManifestEntry::STATUS_DELETED)
      decoded[1].sequence_number.should be_nil
      decoded[1].data_file.lower_bounds.should be_nil
    end
  end
end
