require "./ocf"

module Querious
  module Avro
    # Apache Iceberg v2 `manifest_file` record (entry inside a `manifest_list` Avro OCF file).
    struct IcebergManifestListEntry
      CONTENT_DATA    = 0_i32
      CONTENT_DELETES = 1_i32

      getter manifest_path : ::String
      getter manifest_length : Int64
      getter partition_spec_id : Int32
      getter content : Int32
      getter sequence_number : Int64
      getter min_sequence_number : Int64
      getter added_snapshot_id : Int64
      getter added_files_count : Int32
      getter existing_files_count : Int32
      getter deleted_files_count : Int32
      getter added_rows_count : Int64
      getter existing_rows_count : Int64
      getter deleted_rows_count : Int64

      def initialize(
        @manifest_path : ::String,
        @manifest_length : Int64,
        @partition_spec_id : Int32 = 0_i32,
        @content : Int32 = CONTENT_DATA,
        @sequence_number : Int64 = 1_i64,
        @min_sequence_number : Int64 = 1_i64,
        @added_snapshot_id : Int64 = 0_i64,
        @added_files_count : Int32 = 0_i32,
        @existing_files_count : Int32 = 0_i32,
        @deleted_files_count : Int32 = 0_i32,
        @added_rows_count : Int64 = 0_i64,
        @existing_rows_count : Int64 = 0_i64,
        @deleted_rows_count : Int64 = 0_i64,
      )
      end
    end

    # Apache Iceberg v2 `data_file` record embedded inside a `manifest_entry`.
    struct IcebergDataFile
      CONTENT_DATA             = 0_i32
      CONTENT_POSITION_DELETES = 1_i32
      CONTENT_EQUALITY_DELETES = 2_i32

      getter content : Int32
      getter file_path : ::String
      getter file_format : ::String
      getter record_count : Int64
      getter file_size_in_bytes : Int64
      getter lower_bounds : Hash(Int32, Bytes)?
      getter upper_bounds : Hash(Int32, Bytes)?
      getter null_value_counts : Hash(Int32, Int64)?

      def initialize(
        @file_path : ::String,
        @file_format : ::String,
        @record_count : Int64,
        @file_size_in_bytes : Int64,
        @content : Int32 = CONTENT_DATA,
        @lower_bounds : Hash(Int32, Bytes)? = nil,
        @upper_bounds : Hash(Int32, Bytes)? = nil,
        @null_value_counts : Hash(Int32, Int64)? = nil,
      )
      end
    end

    # Apache Iceberg v2 `manifest_entry` record inside a manifest Avro OCF file.
    struct IcebergManifestEntry
      STATUS_EXISTING = 0_i32
      STATUS_ADDED    = 1_i32
      STATUS_DELETED  = 2_i32

      getter status : Int32
      getter snapshot_id : Int64?
      getter sequence_number : Int64?
      getter file_sequence_number : Int64?
      getter data_file : IcebergDataFile

      def initialize(
        @status : Int32,
        @data_file : IcebergDataFile,
        @snapshot_id : Int64? = nil,
        @sequence_number : Int64? = nil,
        @file_sequence_number : Int64? = nil,
      )
      end
    end

    # Spec-compliant Apache Iceberg v2 `manifest_list` (`manifest_file`) binary Avro OCF codec.
    module IcebergManifestListCodec
      extend self

      SCHEMA_JSON = <<-JSON
      {
        "type": "record",
        "name": "manifest_file",
        "fields": [
          {"name": "manifest_path", "type": "string", "field-id": 500},
          {"name": "manifest_length", "type": "long", "field-id": 501},
          {"name": "partition_spec_id", "type": "int", "field-id": 502},
          {"name": "content", "type": "int", "field-id": 517},
          {"name": "sequence_number", "type": "long", "field-id": 515},
          {"name": "min_sequence_number", "type": "long", "field-id": 516},
          {"name": "added_snapshot_id", "type": "long", "field-id": 503},
          {"name": "added_files_count", "type": "int", "field-id": 504},
          {"name": "existing_files_count", "type": "int", "field-id": 505},
          {"name": "deleted_files_count", "type": "int", "field-id": 506},
          {"name": "added_rows_count", "type": "long", "field-id": 512},
          {"name": "existing_rows_count", "type": "long", "field-id": 513},
          {"name": "deleted_rows_count", "type": "long", "field-id": 514}
        ]
      }
      JSON

      SCHEMA = Schema.parse(SCHEMA_JSON)

      def write(
        entries : ::Array(IcebergManifestListEntry),
        io : IO,
        codec : OcfCodec = OcfCodec::Deflate,
        snapshot_id : Int64? = nil,
        parent_snapshot_id : Int64? = nil,
        sequence_number : Int64? = nil,
      ) : Int64
        meta = Hash(::String, ::String | Bytes).new
        meta["format-version"] = "2"
        meta["snapshot-id"] = snapshot_id.to_s if snapshot_id
        meta["parent-snapshot-id"] = parent_snapshot_id.to_s if parent_snapshot_id
        meta["sequence-number"] = sequence_number.to_s if sequence_number

        OcfWriter.open(io, SCHEMA, codec: codec, metadata: meta) do |w|
          entries.each do |e|
            rec = Hash(::String, Value).new(initial_capacity: 13)
            rec["manifest_path"] = e.manifest_path
            rec["manifest_length"] = e.manifest_length
            rec["partition_spec_id"] = e.partition_spec_id
            rec["content"] = e.content
            rec["sequence_number"] = e.sequence_number
            rec["min_sequence_number"] = e.min_sequence_number
            rec["added_snapshot_id"] = e.added_snapshot_id
            rec["added_files_count"] = e.added_files_count
            rec["existing_files_count"] = e.existing_files_count
            rec["deleted_files_count"] = e.deleted_files_count
            rec["added_rows_count"] = e.added_rows_count
            rec["existing_rows_count"] = e.existing_rows_count
            rec["deleted_rows_count"] = e.deleted_rows_count
            w.append(rec)
          end
        end
      end

      def encode(
        entries : ::Array(IcebergManifestListEntry),
        codec : OcfCodec = OcfCodec::Deflate,
        snapshot_id : Int64? = nil,
        parent_snapshot_id : Int64? = nil,
        sequence_number : Int64? = nil,
      ) : Bytes
        io = IO::Memory.new
        write(entries, io, codec: codec, snapshot_id: snapshot_id, parent_snapshot_id: parent_snapshot_id, sequence_number: sequence_number)
        io.to_slice
      end

      def read(io : IO) : ::Array(IcebergManifestListEntry)
        reader = OcfReader.new(io)
        entries = [] of IcebergManifestListEntry
        reader.each do |val|
          rec = val.as(Hash(::String, Value))
          entries << IcebergManifestListEntry.new(
            manifest_path: rec["manifest_path"].as(::String),
            manifest_length: rec["manifest_length"].as(Int64),
            partition_spec_id: rec["partition_spec_id"]?.try(&.as(Int32)) || 0_i32,
            content: rec["content"]?.try(&.as(Int32)) || 0_i32,
            sequence_number: rec["sequence_number"]?.try(&.as(Int64)) || 0_i64,
            min_sequence_number: rec["min_sequence_number"]?.try(&.as(Int64)) || 0_i64,
            added_snapshot_id: rec["added_snapshot_id"]?.try(&.as(Int64)) || 0_i64,
            added_files_count: rec["added_files_count"]?.try(&.as(Int32)) || 0_i32,
            existing_files_count: rec["existing_files_count"]?.try(&.as(Int32)) || 0_i32,
            deleted_files_count: rec["deleted_files_count"]?.try(&.as(Int32)) || 0_i32,
            added_rows_count: rec["added_rows_count"]?.try(&.as(Int64)) || 0_i64,
            existing_rows_count: rec["existing_rows_count"]?.try(&.as(Int64)) || 0_i64,
            deleted_rows_count: rec["deleted_rows_count"]?.try(&.as(Int64)) || 0_i64,
          )
        end
        entries
      end

      def decode(bytes : Bytes) : ::Array(IcebergManifestListEntry)
        read(IO::Memory.new(bytes, writable: false))
      end
    end

    # Spec-compliant Apache Iceberg v2 `manifest_entry` binary Avro OCF codec.
    # Encodes integer-keyed maps (`null_value_counts`, `lower_bounds`, `upper_bounds`)
    # using Iceberg's Avro `array<record(key, value)>` representation with `"logicalType": "map"`.
    module IcebergManifestCodec
      extend self

      SCHEMA_JSON = <<-JSON
      {
        "type": "record",
        "name": "manifest_entry",
        "fields": [
          {"name": "status", "type": "int", "field-id": 0},
          {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
          {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
          {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
          {
            "name": "data_file",
            "field-id": 2,
            "type": {
              "type": "record",
              "name": "r2",
              "fields": [
                {"name": "content", "type": "int", "field-id": 134},
                {"name": "file_path", "type": "string", "field-id": 100},
                {"name": "file_format", "type": "string", "field-id": 101},
                {"name": "record_count", "type": "long", "field-id": 103},
                {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                {
                  "name": "null_value_counts",
                  "field-id": 110,
                  "default": null,
                  "type": [
                    "null",
                    {
                      "type": "array",
                      "logicalType": "map",
                      "items": {
                        "type": "record",
                        "name": "k119_v120",
                        "fields": [
                          {"name": "key", "type": "int", "field-id": 119},
                          {"name": "value", "type": "long", "field-id": 120}
                        ]
                      }
                    }
                  ]
                },
                {
                  "name": "lower_bounds",
                  "field-id": 125,
                  "default": null,
                  "type": [
                    "null",
                    {
                      "type": "array",
                      "logicalType": "map",
                      "items": {
                        "type": "record",
                        "name": "k126_v127",
                        "fields": [
                          {"name": "key", "type": "int", "field-id": 126},
                          {"name": "value", "type": "bytes", "field-id": 127}
                        ]
                      }
                    }
                  ]
                },
                {
                  "name": "upper_bounds",
                  "field-id": 128,
                  "default": null,
                  "type": [
                    "null",
                    {
                      "type": "array",
                      "logicalType": "map",
                      "items": {
                        "type": "record",
                        "name": "k129_v130",
                        "fields": [
                          {"name": "key", "type": "int", "field-id": 129},
                          {"name": "value", "type": "bytes", "field-id": 130}
                        ]
                      }
                    }
                  ]
                }
              ]
            }
          }
        ]
      }
      JSON

      SCHEMA = Schema.parse(SCHEMA_JSON)

      def write(
        entries : ::Array(IcebergManifestEntry),
        io : IO,
        codec : OcfCodec = OcfCodec::Deflate,
        schema_json : ::String? = nil,
        partition_spec_id : Int32 = 0,
        content : ::String = "data",
      ) : Int64
        meta = Hash(::String, ::String | Bytes).new
        meta["format-version"] = "2"
        meta["content"] = content
        meta["partition-spec-id"] = partition_spec_id.to_s
        meta["schema"] = schema_json if schema_json

        OcfWriter.open(io, SCHEMA, codec: codec, metadata: meta) do |w|
          entries.each do |e|
            df = e.data_file
            df_rec = Hash(::String, Value).new(initial_capacity: 8)
            df_rec["content"] = df.content
            df_rec["file_path"] = df.file_path
            df_rec["file_format"] = df.file_format
            df_rec["record_count"] = df.record_count
            df_rec["file_size_in_bytes"] = df.file_size_in_bytes
            df_rec["null_value_counts"] = encode_int_long_map(df.null_value_counts)
            df_rec["lower_bounds"] = encode_int_bytes_map(df.lower_bounds)
            df_rec["upper_bounds"] = encode_int_bytes_map(df.upper_bounds)

            rec = Hash(::String, Value).new(initial_capacity: 5)
            rec["status"] = e.status
            rec["snapshot_id"] = e.snapshot_id
            rec["sequence_number"] = e.sequence_number
            rec["file_sequence_number"] = e.file_sequence_number
            rec["data_file"] = df_rec
            w.append(rec)
          end
        end
      end

      def encode(
        entries : ::Array(IcebergManifestEntry),
        codec : OcfCodec = OcfCodec::Deflate,
        schema_json : ::String? = nil,
        partition_spec_id : Int32 = 0,
        content : ::String = "data",
      ) : Bytes
        io = IO::Memory.new
        write(entries, io, codec: codec, schema_json: schema_json, partition_spec_id: partition_spec_id, content: content)
        io.to_slice
      end

      def read(io : IO) : ::Array(IcebergManifestEntry)
        reader = OcfReader.new(io)
        entries = [] of IcebergManifestEntry
        reader.each do |val|
          rec = val.as(Hash(::String, Value))
          df_rec = rec["data_file"].as(Hash(::String, Value))
          df = IcebergDataFile.new(
            content: df_rec["content"]?.try(&.as(Int32)) || 0_i32,
            file_path: df_rec["file_path"].as(::String),
            file_format: df_rec["file_format"].as(::String),
            record_count: df_rec["record_count"].as(Int64),
            file_size_in_bytes: df_rec["file_size_in_bytes"].as(Int64),
            null_value_counts: decode_int_long_map(df_rec["null_value_counts"]?),
            lower_bounds: decode_int_bytes_map(df_rec["lower_bounds"]?),
            upper_bounds: decode_int_bytes_map(df_rec["upper_bounds"]?),
          )
          entries << IcebergManifestEntry.new(
            status: rec["status"].as(Int32),
            snapshot_id: rec["snapshot_id"]?.as?(Int64),
            sequence_number: rec["sequence_number"]?.as?(Int64),
            file_sequence_number: rec["file_sequence_number"]?.as?(Int64),
            data_file: df,
          )
        end
        entries
      end

      def decode(bytes : Bytes) : ::Array(IcebergManifestEntry)
        read(IO::Memory.new(bytes, writable: false))
      end

      private def encode_int_long_map(map : Hash(Int32, Int64)?) : Value
        return nil unless map
        arr = ::Array(Value).new(map.size)
        map.each do |k, v|
          kv = Hash(::String, Value).new(initial_capacity: 2)
          kv["key"] = k
          kv["value"] = v
          arr << kv
        end
        arr
      end

      private def encode_int_bytes_map(map : Hash(Int32, Bytes)?) : Value
        return nil unless map
        arr = ::Array(Value).new(map.size)
        map.each do |k, v|
          kv = Hash(::String, Value).new(initial_capacity: 2)
          kv["key"] = k
          kv["value"] = v
          arr << kv
        end
        arr
      end

      private def decode_int_long_map(val : Value?) : Hash(Int32, Int64)?
        return nil if val.nil?
        arr = val.as(::Array(Value))
        out = Hash(Int32, Int64).new(initial_capacity: arr.size)
        arr.each do |el|
          kv = el.as(Hash(::String, Value))
          out[kv["key"].as(Int32)] = kv["value"].as(Int64)
        end
        out
      end

      private def decode_int_bytes_map(val : Value?) : Hash(Int32, Bytes)?
        return nil if val.nil?
        arr = val.as(::Array(Value))
        out = Hash(Int32, Bytes).new(initial_capacity: arr.size)
        arr.each do |el|
          kv = el.as(Hash(::String, Value))
          out[kv["key"].as(Int32)] = kv["value"].as(Bytes)
        end
        out
      end
    end
  end
end
