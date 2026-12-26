require "./spec_helper"

describe Arrow::Avro::Format do
  it "registers and resolves via Arrow::File::Registry and round-trips all OCF codecs with zero MemoryPool leaks" do
    registry = Arrow::File::Registry.new
    default_fmt = Arrow::Avro::Format.new
    registry.register(default_fmt)

    registry.for_name?("avro").should be(default_fmt)
    registry.for_name?("AVRO").should be(default_fmt)
    registry.for_path?("s3://bucket/data/events.avro").should be(default_fmt)
    registry.for_path?("events.AVRO?version=1").should be(default_fmt)
    registry.for_path?("events.parquet").should be_nil
    default_fmt.name.should eq("avro")
    default_fmt.file_extensions.should eq([".avro"])
    default_fmt.writer_options.codec.should eq(Arrow::Avro::OcfCodec::Null)
    default_fmt.writer_options.block_rows.should eq(4096)
    default_fmt.writer_options.batch_size.should eq(4096)

    schema = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
      Arrow::Field.new("score", Arrow::DataType.float64, nullable: true),
    ])

    [Arrow::Avro::OcfCodec::Null, Arrow::Avro::OcfCodec::Deflate, Arrow::Avro::OcfCodec::Snappy].each do |codec|
      pool = Arrow::MemoryPool.new
      begin
        wopts = Arrow::Avro::WriterOptions.new(codec: codec, block_rows: 15, batch_size: 20)
        fmt : Arrow::File::Format = Arrow::Avro::Format.new(wopts)

        n = 55
        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values((0...30).map(&.to_i64), pool: pool).as(Arrow::ColumnArray),
          Arrow::Utf8ViewArray.from_nullable((0...30).map { |i| i % 5 == 0 ? nil : "row-#{i}" }, pool: pool).as(Arrow::ColumnArray),
          Arrow::Float64Array.from_nullable((0...30).map { |i| i % 4 == 0 ? nil : i * 1.5 }, pool: pool).as(Arrow::ColumnArray),
        ])
        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values((30...n).map(&.to_i64), pool: pool).as(Arrow::ColumnArray),
          Arrow::Utf8ViewArray.from_nullable((30...n).map { |i| i % 5 == 0 ? nil : "row-#{i}" }, pool: pool).as(Arrow::ColumnArray),
          Arrow::Float64Array.from_nullable((30...n).map { |i| i % 4 == 0 ? nil : i * 1.5 }, pool: pool).as(Arrow::ColumnArray),
        ])

        io = IO::Memory.new
        begin
          fmt.write_batches(io, schema, [b1, b2])
        ensure
          b1.release
          b2.release
        end
        bytes = io.to_slice

        # Verify read_metadata via Arrow::File::Metadata
        meta = fmt.read_metadata(IO::Memory.new(bytes, writable: false))
        meta.is_a?(Arrow::File::Metadata).should be_true
        meta.is_a?(Arrow::Avro::FileMetadata).should be_true
        meta.schema.column_names.should eq(["id", "name", "score"])
        meta.row_count.should eq(n.to_i64)
        meta.row_group_count.should eq(4) # 30 -> 2 blocks (15+15), 25 -> 2 blocks (15+10)
        meta.as(Arrow::Avro::FileMetadata).codec.should eq(codec)

        # Verify read_all + ReadMetrics
        metrics = Arrow::Stats::ReadMetrics.new
        opts = Arrow::File::ReadOptions.new(pool: pool, metrics: metrics)
        batches = fmt.read_all(IO::Memory.new(bytes, writable: false), opts)
        begin
          batches.sum(&.row_count).should eq(n)
          metrics.files_total.should eq(1_i64)
          metrics.files_read.should eq(1_i64)
          metrics.row_groups_read.should eq(4_i64)
          metrics.rows_read.should eq(n.to_i64)

          row_idx = 0
          batches.each do |rb|
            rb.row_count.times do |r|
              rb[0].as(Arrow::Int64Array)[r].should eq(row_idx.to_i64)
              rb[1].as(Arrow::Utf8ViewArray)[r].should eq(row_idx % 5 == 0 ? nil : "row-#{row_idx}")
              rb[2].as(Arrow::Float64Array)[r].should eq(row_idx % 4 == 0 ? nil : row_idx * 1.5)
              row_idx += 1
            end
          end
        ensure
          batches.each(&.release)
        end

        # Verify open_stream with projection + limit + early close + write_stream
        proj_opts = Arrow::File::ReadOptions.new(projection: [0, 1], limit: 25_i64, pool: pool)
        stream = fmt.open_stream(IO::Memory.new(bytes, writable: false), proj_opts)
        stream.schema.column_names.should eq(["id", "name"])

        out_io = IO::Memory.new
        written_rows = fmt.write_stream(out_io, stream)
        written_rows.should eq(25_i64)

        out_meta = fmt.read_metadata(IO::Memory.new(out_io.to_slice, writable: false))
        out_meta.row_count.should eq(25_i64)
        out_meta.schema.column_names.should eq(["id", "name"])

        # Verify AlwaysFalse predicate pruning and limit = 0
        af_metrics = Arrow::Stats::ReadMetrics.new
        af_batches = fmt.read_all(
          IO::Memory.new(bytes, writable: false),
          Arrow::File::ReadOptions.new(
            predicates: [Arrow::Predicate.always_false],
            pool: pool,
            metrics: af_metrics,
          ),
        )
        af_batches.should be_empty
        af_metrics.files_pruned.should eq(1_i64)

        zero_batches = fmt.read_all(
          IO::Memory.new(bytes, writable: false),
          Arrow::File::ReadOptions.new(limit: 0_i64, pool: pool),
        )
        zero_batches.should be_empty

        # Verify cancellation token
        token = Arrow::CancellationToken.new
        token.cancel
        expect_raises(Arrow::CancelledError) do
          fmt.open_stream(
            IO::Memory.new(bytes, writable: false),
            Arrow::File::ReadOptions.new(pool: pool, cancellation: token),
          )
        end

        pool.used_bytes.should eq(0_i64)
        pool.live_allocations.should eq(0_i64)
      ensure
        pool.trim_cache
      end
    end
  end
end

describe "Arrow::Avro::Format#write_stream" do
  it "closes the stream when it refuses the schema" do
    pool = Arrow::MemoryPool.new
    column = Arrow::Decimal128Array.from_values([1_i128], 38, -2, pool: pool)
    schema = Arrow::Schema.new([Arrow::Field.new("a", column.data_type, nullable: true)])
    batch = Arrow::RecordBatch.new(schema, [column] of Arrow::ColumnArray)
    stream = Arrow::ArrayBatchStream.from_retained(schema, [batch])
    batch.release
    expect_raises(Arrow::Avro::SchemaError) { Arrow::Avro::Format.new.write_stream(IO::Memory.new, stream) }
    pool.live_allocations.should eq 0
  end
end
