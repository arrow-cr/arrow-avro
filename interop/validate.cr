require "file_utils"
require "json"
require "../src/querious-avro"

# Self-contained external interoperability validation for querious-avro:
#   - Crystal -> Rust apache-avro 0.23 (null, deflate, snappy, Iceberg manifest_list & manifest)
#   - Crystal -> DuckDB CLI read_avro (null, deflate, snappy, Iceberg manifest_list & manifest)
#   - Rust apache-avro 0.23 -> Crystal OcfReader + AvroBatchReader (null, deflate, snappy)
#
# Run from shards/querious-avro:
#   crystal run -Dexecution_context interop/validate.cr

INTEROP_RS_DIR      = File.expand_path("rs", __DIR__)
INTEROP_RS_MANIFEST = File.join(INTEROP_RS_DIR, "Cargo.toml")
INTEROP_RS_BIN      = File.join(INTEROP_RS_DIR, "target", "release", "avro_interop_rs")

def run_cmd(cmd : String, args : Array(String), chdir : String? = nil) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(cmd, args, output: out_io, error: err_io, chdir: chdir)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

def rust_validator_stale? : Bool
  return true unless File.exists?(INTEROP_RS_BIN)
  bin_mtime = File.info(INTEROP_RS_BIN).modification_time
  [INTEROP_RS_MANIFEST, File.join(INTEROP_RS_DIR, "src", "main.rs")].any? do |src|
    File.exists?(src) && File.info(src).modification_time > bin_mtime
  end
end

def ensure_rust_validator! : String
  if rust_validator_stale?
    puts "  · Building Rust validator (#{INTEROP_RS_MANIFEST})..."
    STDOUT.flush
    cargo = Process.find_executable("cargo") || raise "cargo not found in PATH"
    code, out_s, err_s = run_cmd(cargo, ["build", "--release", "--manifest-path", INTEROP_RS_MANIFEST])
    unless code == 0
      raise "cargo build failed (exit=#{code}):\n#{err_s}\n#{out_s}"
    end
  end
  INTEROP_RS_BIN
end

def json_semantic_eq(actual : JSON::Any, expected : JSON::Any) : Bool
  a = actual.raw
  b = expected.raw
  case {a, b}
  when {Nil, Nil}
    true
  when {Bool, Bool}
    a == b
  when {String, String}
    a == b
  when {Int64, Int64}
    a == b
  when {Float64, Float64}
    return true if a == b
    diff = (a - b).abs
    scale = Math.max(Math.max(a.abs, b.abs), 1.0)
    diff <= 1e-12 * scale
  when {Int64, Float64}
    af = a.to_f64
    diff = (af - b).abs
    scale = Math.max(Math.max(af.abs, b.abs), 1.0)
    diff <= 1e-12 * scale
  when {Float64, Int64}
    bf = b.to_f64
    diff = (a - bf).abs
    scale = Math.max(Math.max(a.abs, bf.abs), 1.0)
    diff <= 1e-12 * scale
  when {Array(JSON::Any), Array(JSON::Any)}
    return false unless a.size == b.size
    a.each_with_index do |av, idx|
      return false unless json_semantic_eq(av, b[idx])
    end
    true
  when {Hash(String, JSON::Any), Hash(String, JSON::Any)}
    return false unless a.size == b.size
    a.each do |k, av|
      bv = b[k]?
      return false unless bv
      return false unless json_semantic_eq(av, bv)
    end
    true
  else
    false
  end
end

def avro_value_to_json(val : Querious::Avro::Value) : JSON::Any
  case val
  when Nil     then JSON::Any.new(nil)
  when Bool    then JSON::Any.new(val)
  when Int32   then JSON::Any.new(val.to_i64)
  when Int64   then JSON::Any.new(val)
  when Float32 then JSON::Any.new(val.to_f64)
  when Float64 then JSON::Any.new(val)
  when String  then JSON::Any.new(val)
  when Bytes   then JSON::Any.new(val.hexstring)
  when Querious::Avro::UnionValue
    avro_value_to_json(val.value)
  when Array(Querious::Avro::Value)
    JSON::Any.new(val.map { |el| avro_value_to_json(el) })
  when Hash(String, Querious::Avro::Value)
    h = Hash(String, JSON::Any).new(initial_capacity: val.size)
    val.each { |k, v| h[k] = avro_value_to_json(v) }
    JSON::Any.new(h)
  else
    JSON::Any.new(val.to_s)
  end
end

puts "========================================================================"
puts "[querious-avro] External Interop Validation (apache-avro 0.23 + DuckDB)"
puts "========================================================================"
STDOUT.flush

t0 = Time.instant
work_dir = File.tempname("querious_avro_interop")
Dir.mkdir_p(work_dir)
errors = [] of String

begin
  rust_bin = ensure_rust_validator!
  duckdb = Process.find_executable("duckdb") || raise "duckdb CLI not found in PATH"

  avro_crystal_dir = File.join(work_dir, "avro_crystal")
  avro_rust_dir = File.join(work_dir, "avro_rust")
  Dir.mkdir_p(avro_crystal_dir)
  Dir.mkdir_p(avro_rust_dir)

  pool = Querious::Columnar::MemoryPool.new
  avro_arrow_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("score", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: false),
    Querious::Columnar::Field.new("count", Querious::Columnar::DataType.int32, nullable: true),
  ])

  row_count = 150
  ids = Array(Int64).new(row_count) { |i| i == 0 ? 0_i64 : (i == 1 ? -77_i64 : i.to_i64 * 5_i64) }
  names = Array(String).new(row_count) { |i| i % 20 == 0 ? "uni_#{i}_héllo" : sprintf("rec_%04d", i) }
  scores = Array(Float64?).new(row_count) { |i| i % 3 == 0 ? nil : (i.to_f64 * 1.5 - 10.25) }
  actives = Array(Bool).new(row_count) { |i| i.even? }
  counts = Array(Int32?).new(row_count) { |i| i % 5 == 0 ? nil : (i * 2 - 10) }

  expected_crystal_rows = Array(JSON::Any).new(row_count) do |i|
    JSON::Any.new({
      "id"     => JSON::Any.new(ids[i]),
      "name"   => JSON::Any.new(names[i]),
      "score"  => scores[i] ? JSON::Any.new(scores[i].not_nil!) : JSON::Any.new(nil),
      "active" => JSON::Any.new(actives[i]),
      "count"  => counts[i] ? JSON::Any.new(counts[i].not_nil!.to_i64) : JSON::Any.new(nil),
    })
  end
  expected_json_str = expected_crystal_rows.to_json

  batch = Querious::Columnar::RecordBatch.new(avro_arrow_schema, [
    Querious::Columnar::Int64Array.from_values(ids, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(names, pool: pool),
    Querious::Columnar::Float64Array.from_nullable(scores, pool: pool),
    Querious::Columnar::BooleanArray.from_values(actives, pool: pool),
    Querious::Columnar::Int32Array.from_nullable(counts, pool: pool),
  ] of Querious::Columnar::ColumnArray)

  begin
    [
      {"crystal_null", Querious::Avro::OcfCodec::Null},
      {"crystal_deflate", Querious::Avro::OcfCodec::Deflate},
      {"crystal_snappy", Querious::Avro::OcfCodec::Snappy},
    ].each do |stem, codec|
      bytes = Querious::Avro::AvroWriter.write_batches([batch], avro_arrow_schema, codec: codec, block_rows: 40)
      File.write(File.join(avro_crystal_dir, "#{stem}.avro"), bytes)
      File.write(File.join(avro_crystal_dir, "#{stem}.expected.json"), expected_json_str)
    end
  ensure
    batch.release
  end

  ml_entries = [
    Querious::Avro::IcebergManifestListEntry.new(
      manifest_path: "s3://lake/db/events/metadata/snap-1001-m0.avro",
      manifest_length: 4096_i64,
      partition_spec_id: 0_i32,
      content: Querious::Avro::IcebergManifestListEntry::CONTENT_DATA,
      sequence_number: 1_i64,
      min_sequence_number: 1_i64,
      added_snapshot_id: 1001_i64,
      added_files_count: 2_i32,
      added_rows_count: 5000_i64,
    ),
    Querious::Avro::IcebergManifestListEntry.new(
      manifest_path: "s3://lake/db/events/metadata/snap-1002-m1.avro",
      manifest_length: 8192_i64,
      partition_spec_id: 0_i32,
      content: Querious::Avro::IcebergManifestListEntry::CONTENT_DATA,
      sequence_number: 2_i64,
      min_sequence_number: 2_i64,
      added_snapshot_id: 1002_i64,
      added_files_count: 1_i32,
      added_rows_count: 2500_i64,
    ),
  ]
  File.write(
    File.join(avro_crystal_dir, "crystal_iceberg_manifest_list.avro"),
    Querious::Avro::IcebergManifestListCodec.encode(
      ml_entries,
      codec: Querious::Avro::OcfCodec::Deflate,
      snapshot_id: 1002_i64,
      sequence_number: 2_i64,
    ),
  )

  m_entries = [
    Querious::Avro::IcebergManifestEntry.new(
      status: Querious::Avro::IcebergManifestEntry::STATUS_ADDED,
      snapshot_id: 1001_i64,
      sequence_number: 1_i64,
      file_sequence_number: 1_i64,
      data_file: Querious::Avro::IcebergDataFile.new(
        file_path: "s3://lake/db/events/data/part-0001.parquet",
        file_format: "PARQUET",
        record_count: 2500_i64,
        file_size_in_bytes: 131_072_i64,
        null_value_counts: {1 => 0_i64, 2 => 12_i64},
        lower_bounds: {1 => Bytes[1_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8]},
        upper_bounds: {1 => Bytes[250_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8]},
      ),
    ),
    Querious::Avro::IcebergManifestEntry.new(
      status: Querious::Avro::IcebergManifestEntry::STATUS_EXISTING,
      snapshot_id: 1000_i64,
      sequence_number: nil,
      file_sequence_number: nil,
      data_file: Querious::Avro::IcebergDataFile.new(
        file_path: "s3://lake/db/events/data/part-0000.parquet",
        file_format: "PARQUET",
        record_count: 1000_i64,
        file_size_in_bytes: 65_536_i64,
      ),
    ),
  ]
  File.write(
    File.join(avro_crystal_dir, "crystal_iceberg_manifest.avro"),
    Querious::Avro::IcebergManifestCodec.encode(m_entries, codec: Querious::Avro::OcfCodec::Deflate),
  )
  puts "  · Crystal wrote 5 Avro OCF files (null, deflate, snappy, Iceberg manifest_list & manifest)"

  # Direction 1: Crystal -> Rust apache-avro 0.23
  code, out_s, err_s = run_cmd(rust_bin, [avro_crystal_dir, avro_rust_dir])
  if code == 0
    rust_rep = JSON.parse(out_s)
    verified_n = rust_rep["crystal_verified"].as_i
    if verified_n == 5
      puts "  · Crystal -> Rust apache-avro 0.23 PASS (verified #{verified_n}/5 Crystal Avro files)"
    else
      errors << "Crystal -> Rust apache-avro verified #{verified_n}/5 files"
    end
  else
    err_summary = err_s.strip.empty? ? "exit=#{code}" : err_s.strip
    errors << "Crystal -> Rust apache-avro failed: #{err_summary}"
  end

  # Direction 2: Crystal -> DuckDB CLI read_avro
  ic, _iout, ierr = run_cmd(duckdb, ["-c", "INSTALL avro;"])
  if ic != 0
    errors << "DuckDB INSTALL avro failed (exit=#{ic}, err=#{ierr.strip})"
  end
  expected_id_sum = ids.sum
  expected_non_null_scores = scores.count { |s| !s.nil? }
  ["crystal_null.avro", "crystal_deflate.avro", "crystal_snappy.avro"].each do |fname|
    fpath = File.join(avro_crystal_dir, fname)
    dc, dout, derr = run_cmd(duckdb, ["-csv", "-noheader", "-c", "LOAD avro; SELECT COUNT(*), SUM(id), COUNT(score) FROM read_avro('#{fpath}');"])
    if dc == 0 && dout.strip == "#{row_count},#{expected_id_sum},#{expected_non_null_scores}"
      puts "  · Crystal -> DuckDB read_avro #{fname} PASS (#{dout.strip})"
    else
      errors << "DuckDB read_avro #{fname} failed (exit=#{dc}, out=#{dout.strip.inspect}, err=#{derr.strip})"
    end
  end

  ml_path = File.join(avro_crystal_dir, "crystal_iceberg_manifest_list.avro")
  dc_ml, dout_ml, derr_ml = run_cmd(duckdb, ["-csv", "-noheader", "-c", "LOAD avro; SELECT COUNT(*), SUM(added_rows_count) FROM read_avro('#{ml_path}');"])
  if dc_ml == 0 && dout_ml.strip == "2,7500"
    puts "  · Crystal -> DuckDB read_avro crystal_iceberg_manifest_list.avro PASS (#{dout_ml.strip})"
  else
    errors << "DuckDB read_avro crystal_iceberg_manifest_list.avro failed (exit=#{dc_ml}, out=#{dout_ml.strip.inspect}, err=#{derr_ml.strip})"
  end

  m_path = File.join(avro_crystal_dir, "crystal_iceberg_manifest.avro")
  dc_m, dout_m, derr_m = run_cmd(duckdb, ["-csv", "-noheader", "-c", "LOAD avro; SELECT COUNT(*), SUM(data_file.record_count) FROM read_avro('#{m_path}');"])
  if dc_m == 0 && dout_m.strip == "2,3500"
    puts "  · Crystal -> DuckDB read_avro crystal_iceberg_manifest.avro PASS (#{dout_m.strip})"
  else
    errors << "DuckDB read_avro crystal_iceberg_manifest.avro failed (exit=#{dc_m}, out=#{dout_m.strip.inspect}, err=#{derr_m.strip})"
  end

  # Direction 3: Rust apache-avro 0.23 -> Crystal OcfReader + AvroBatchReader
  rust_exp_path = File.join(avro_rust_dir, "rust_expected.json")
  if File.exists?(rust_exp_path)
    rust_expected = JSON.parse(File.read(rust_exp_path)).as_a
    ["rust_null.avro", "rust_deflate.avro", "rust_snappy.avro"].each do |fname|
      fpath = File.join(avro_rust_dir, fname)
      raw = File.read(fpath).to_slice

      reader = Querious::Avro::OcfReader.new(IO::Memory.new(raw, writable: false))
      rows = reader.read_all
      if rows.size != rust_expected.size
        errors << "Rust -> Crystal #{fname}: OcfReader row count mismatch (expected #{rust_expected.size}, got #{rows.size})"
        next
      end

      mismatch : String? = nil
      rows.each_with_index do |val, idx|
        actual_j = avro_value_to_json(val)
        unless json_semantic_eq(actual_j, rust_expected[idx])
          mismatch = "Rust -> Crystal #{fname}: OcfReader row #{idx} mismatch (expected=#{rust_expected[idx]}, actual=#{actual_j})"
          break
        end
      end
      if m = mismatch
        errors << m
        next
      end

      breader = Querious::Avro::AvroBatchReader.new(IO::Memory.new(raw, writable: false), pool: pool, projection: [0, 1, 2, 3])
      batches = breader.read_all
      begin
        total_r = batches.sum(&.row_count)
        if total_r != rust_expected.size
          errors << "Rust -> Crystal #{fname}: AvroBatchReader row count mismatch (expected #{rust_expected.size}, got #{total_r})"
        else
          puts "  · Rust -> Crystal #{fname} PASS (OcfReader + AvroBatchReader, #{total_r} rows verified)"
        end
      ensure
        batches.each(&.release)
      end
    end
  else
    errors << "rust_expected.json was not generated by avro_interop_rs"
  end
ensure
  FileUtils.rm_rf(work_dir)
end

elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
if errors.empty?
  puts "=> PASS (#{elapsed_ms}ms)"
  exit(0)
else
  puts "=> FAIL (#{elapsed_ms}ms)"
  errors.each { |e| puts "   ERROR: #{e}" }
  exit(1)
end
