require "arrow-schema"
require "./column_plan"

module Arrow
  module Avro
    # Bi-directional schema mapper between Apache Arrow `Arrow::Schema` / `Arrow::DataType`
    # and `Arrow::Avro::Schema`.
    #
    # | Avro | Arrow |
    # |------|-------|
    # | `null`, `boolean`, `int`, `long`, `float`, `double` | `Null`, `Boolean`, `Int32`, `Int64`, `Float32`, `Float64` |
    # | `string`, `enum` | `Utf8View` |
    # | `enum`, with `enums_as_dictionary` | `Dictionary(Int32, Utf8View)` of the symbols, marked with `ENUM_META_KEY` |
    # | `bytes`, `fixed` | `BinaryView`, `FixedSizeBinary` |
    # | `uuid` on `string` or `fixed` | `FixedSizeBinary(16)`, marked with `LOGICAL_TYPE_META_KEY` |
    # | `decimal` on `bytes` or `fixed`, up to 38 and 76 digits | `Decimal128`, `Decimal256` |
    # | `date` | `Date32` |
    # | `time-millis`, `time-micros` | `Time32(Millisecond)`, `Time64(Microsecond)` |
    # | `arrow.time-nanos` | `Time64(Nanosecond)` |
    # | `timestamp-{millis,micros,nanos}` | `Timestamp` in UTC |
    # | `local-timestamp-{millis,micros,nanos}` | `Timestamp` without a timezone |
    # | `duration` | `Interval(MonthDayNano)` |
    # | `arrow.duration-{seconds,millis,micros,nanos}` | `Duration` |
    # | `record`, `array`, `map` | `Struct`, `List`, `Map` |
    # | union of `null` and one type | that type, nullable |
    # | other unions of up to 128 types | dense `Union`, whose type ids are the indices of the types |
    # | other unions, with `unions_as_json` | `Utf8View` holding text or JSON |
    # | records that contain themselves | `Utf8View` holding JSON |
    #
    # These Arrow types are written like the closest type above: `Float16` as `float`,
    # `Decimal32` and `Decimal64` as `decimal`, `Date64` as `date`, `Time32(Second)` as
    # `time-millis`, `ListView` and `FixedSizeList` as `array`, and `RunEndEncoded` as
    # the type of its values.
    #
    # ```
    # avro_schema = Arrow::Avro::Schema.record("User", [
    #   Arrow::Avro::Field.new("id", Arrow::Avro::Schema.long),
    #   Arrow::Avro::Field.new("name", Arrow::Avro::Schema.nullable(Arrow::Avro::Schema.string)),
    # ])
    # arrow_schema = Arrow::Avro::ArrowSchemaMapper.to_arrow(avro_schema)
    # arrow_schema.column_names # => ["id", "name"]
    # ```
    module ArrowSchemaMapper
      extend self

      # `Arrow::Field` metadata key for logical types. It is `"uuid"` for UUIDs read
      # from Avro. When writing, `"uuid"` selects that type for `FixedSizeBinary(16)`,
      # `BinaryView`, and `Utf8View` columns, `"time-millis"` for `Int32`, and
      # `"time-micros"` for `Int64` columns.
      LOGICAL_TYPE_META_KEY = "avro.logicalType"

      # `Arrow::Field` metadata key for the Avro schema of an enum, in JSON. It is set
      # on enums read as dictionaries, and selects that enum when writing a dictionary.
      ENUM_META_KEY = "avro.enum"

      private EXTENSION_META_KEY = "ARROW:extension:name"
      private UUID_EXTENSION     = "arrow.uuid"

      # Avro field attribute holding an Arrow name that is not a valid Avro name.
      FIELD_NAME_PROP = "arrow-field-name"

      # Name of the only column of a file whose values are not records.
      ROOT_VALUE_NAME = "value"

      # Converts the Avro schema of a file into an `Arrow::Schema`. The fields of a
      # record become columns, and any other type a single one.
      #
      # With `nested_as_json`, arrays, maps, records, and unions become `Utf8View`
      # columns of JSON text, as in arrow-avro 1.0.0. `unions_as_json` does so for
      # unions only. `enums_as_dictionary` maps enums to dictionaries, and
      # `uuids_as_text` maps UUIDs stored as `string` to `Utf8View`.
      def to_arrow(
        avro_schema : Schema,
        *,
        nested_as_json : Bool = false,
        unions_as_json : Bool = false,
        enums_as_dictionary : Bool = false,
        uuids_as_text : Bool = false,
      ) : Arrow::Schema
        types = TypeOptions.new(nested_as_json, unions_as_json, enums_as_dictionary, uuids_as_text)
        to_arrow(avro_schema, ColumnPlan.of_root(avro_schema, types))
      end

      # :nodoc:
      def to_arrow(avro_schema : Schema, plans : ::Array(ColumnPlan)) : Arrow::Schema
        fields = plans.map_with_index do |plan, i|
          plan.field(avro_schema.kind.record? ? arrow_name(avro_schema.fields[i]) : ROOT_VALUE_NAME)
        end
        Arrow::Schema.new(fields)
      end

      # :nodoc:
      def field_metadata(plan : ColumnPlan) : Hash(::String, ::String)?
        kind = plan.kind
        if kind.enum_index?
          {ENUM_META_KEY => plan.schema.to_json}
        elsif plan.schema.logical_type == "uuid"
          if kind.uuid_text? || (kind.fixed? && plan.fixed_size == 16)
            {LOGICAL_TYPE_META_KEY => "uuid", EXTENSION_META_KEY => UUID_EXTENSION}
          elsif kind.string?
            {LOGICAL_TYPE_META_KEY => "uuid"}
          end
        end
      end

      # :nodoc:
      def arrow_name(field : Field) : ::String
        field.extra_props.try(&.[FIELD_NAME_PROP]?).try(&.as_s?) || field.name
      end

      # Maps an individual Avro `schema` to a `{Arrow::DataType, nullable}` pair.
      #
      # The options are those of `#to_arrow`.
      def avro_type_to_arrow(
        schema : Schema,
        *,
        nested_as_json : Bool = false,
        unions_as_json : Bool = false,
        enums_as_dictionary : Bool = false,
        uuids_as_text : Bool = false,
      ) : {Arrow::DataType, Bool}
        plan = ColumnPlan.create(schema, TypeOptions.new(nested_as_json, unions_as_json, enums_as_dictionary, uuids_as_text))
        {plan.data_type, plan.nullable?}
      end

      # Returns `true` if `schema` is a decimal that `Arrow::DataType.decimal128` can
      # represent. Per the Avro specification decimals that no Arrow type can represent
      # are read as their underlying `bytes`/`fixed` type.
      def decimal128?(schema : Schema) : Bool
        decimal?(schema, 1..38)
      end

      # Returns `true` if `schema` is a decimal that needs `Arrow::DataType.decimal256`.
      def decimal256?(schema : Schema) : Bool
        decimal?(schema, 39..76)
      end

      private def decimal?(schema : Schema, precisions : Range(Int32, Int32)) : Bool
        return false unless schema.logical_type == "decimal"
        precision = schema.precision || 38
        precisions.includes?(precision) && 0 <= (schema.scale || 0) <= precision
      end

      # Converts an `arrow_schema` into an Avro record `Schema` named `record_name`.
      #
      # Names that Avro does not allow are altered, and kept in `FIELD_NAME_PROP`.
      #
      # Raises `SchemaError` if a type has no Avro equivalent.
      def from_arrow(arrow_schema : Arrow::Schema, record_name : ::String = "record", namespace : ::String? = nil) : Schema
        fields = SchemaWriter.new(record_name, namespace).fields(arrow_schema.fields, record_name)
        Schema.record(record_name, fields, namespace: namespace)
      end

      # Maps an `Arrow::DataType` to its corresponding Avro `Schema`.
      #
      # Raises `SchemaError` if it has none.
      def arrow_type_to_avro(dt : Arrow::DataType) : Schema
        SchemaWriter.new("record", nil).type(dt, "record")
      end

      # :nodoc:
      def uuid?(field : Arrow::Field) : Bool
        metadata = field.metadata || return false
        metadata[LOGICAL_TYPE_META_KEY]? == "uuid" || metadata[EXTENSION_META_KEY]? == UUID_EXTENSION
      end

      # Builds Avro schemas, giving each named type a name of its own.
      private class SchemaWriter
        @names = Set(::String).new
        # Names of `fixed` types that columns share.
        @shared_names = {} of ::String => ::String
        @enums = {} of ::String => Schema

        def initialize(record_name : ::String, @namespace : ::String?)
          @names << record_name
        end

        def fields(columns : Enumerable(Arrow::Field), path : ::String) : ::Array(Field)
          used = Set(::String).new
          columns.map do |column|
            avro_name = unique(used, valid_name(column.name))
            schema = field_type(column, "#{path}_#{avro_name}")
            props = {FIELD_NAME_PROP => JSON::Any.new(column.name)} unless avro_name == column.name
            # A default must be a value of the first type of a union.
            if schema.null_branch_index == 0
              Field.new(avro_name, schema, default: JSON::Any.new(nil), has_default: true, extra_props: props)
            else
              Field.new(avro_name, schema, extra_props: props)
            end
          end
        end

        # Returns the type of the values of `field`, with null if they may be.
        private def field_type(field : Arrow::Field, path : ::String) : Schema
          schema = marked_type(field) || type(field.data_type, path)
          return schema if !field.nullable? || schema.kind.null? || schema.null_branch_index
          return Schema.union([Schema.null] + schema.branches) if schema.kind.union?
          Schema.nullable(schema)
        end

        # Type selected by the metadata of a field.
        private def marked_type(field : Arrow::Field) : Schema?
          metadata = field.metadata || return
          kind = field.data_type.kind
          if kind.dictionary? && field.data_type.dict_value_type.kind.utf8_view?
            return metadata[ENUM_META_KEY]?.try { |json| enum_type(json) }
          end
          case metadata[LOGICAL_TYPE_META_KEY]?
          when "time-millis" then return Schema.time_millis if kind.int32?
          when "time-micros" then return Schema.time_micros if kind.int64?
          end
          return unless ArrowSchemaMapper.uuid?(field)
          if kind.utf8_view?
            Schema.uuid
          elsif kind.binary_view? || (kind.fixed_size_binary? && field.data_type.fixed_byte_width == 16)
            fixed("uuid", 16, "uuid")
          end
        end

        private def enum_type(json : ::String) : Schema
          @enums.put_if_absent(json) do
            parsed = Schema.parse(json)
            raise SchemaError.new("#{ENUM_META_KEY.inspect} metadata holds the Avro schema of another type: #{json}") unless parsed.kind.enum?
            name = unique(@names, parsed.name || "enum")
            Schema.enum(name, parsed.symbols, namespace: parsed.namespace || @namespace, default_symbol: parsed.default_symbol,
              aliases: name == parsed.name ? parsed.aliases : [] of ::String, doc: parsed.doc)
          end
        end

        def type(dt : Arrow::DataType, path : ::String) : Schema
          case dt.kind
          when .null?                                      then Schema.null
          when .boolean?                                   then Schema.boolean
          when .int8?, .int16?, .int32?, .uint8?, .uint16? then Schema.int
          when .int64?, .uint32?, .uint64?                 then Schema.long
          when .float16?, .float32?                        then Schema.float
          when .float64?                                   then Schema.double
          when .utf8_view?                                 then Schema.string
          when .binary_view?                               then Schema.bytes
          when .date32?, .date64?                          then Schema.date
          when .time32?                                    then Schema.time_millis
          when .time64?
            dt.time_unit.try(&.nanosecond?) ? Schema.long("arrow.time-nanos") : Schema.time_micros
          when .timestamp? then timestamp(dt)
          when .duration?  then duration(dt)
          when .interval?  then fixed("duration", 12, "duration")
          when .decimal32?, .decimal64?, .decimal128?, .decimal256?
            # Avro wants a digit for every decimal place.
            Schema.decimal(Math.max(dt.decimal_precision.to_i32, dt.decimal_scale.to_i32), dt.decimal_scale.to_i32)
          when .fixed_size_binary?
            fixed("fixed_#{dt.fixed_byte_width}", dt.fixed_byte_width)
          else
            nested_type(dt, path) || raise SchemaError.new("Arrow type #{dt} has no Avro equivalent")
          end
        end

        private def nested_type(dt : Arrow::DataType, path : ::String) : Schema?
          case dt.kind
          when .dictionary?      then type(dt.dict_value_type, path)
          when .run_end_encoded? then type(dt.run_value_type, path)
          when .list?, .list_view?, .fixed_size_list?
            Schema.array(field_type(dt.child_field, "#{path}_item"))
          when .struct?
            name = unique(@names, path)
            Schema.record(name, fields(dt.child_fields.not_nil!, name), namespace: @namespace)
          when .map?   then map(dt, path)
          when .union? then union(dt, path)
          end
        end

        # A type that all columns share, as its definition depends on nothing else.
        private def fixed(name : ::String, size : Int32, logical_type : ::String? = nil) : Schema
          own_name = @shared_names.put_if_absent(name) { unique(@names, name) }
          Schema.fixed(own_name, size, namespace: @namespace, logical_type: logical_type)
        end

        # Nulls of the members become those of the union, which has one type for them.
        private def union(dt : Arrow::DataType, path : ::String) : Schema
          fields = dt.child_fields.not_nil!
          branches = [] of Schema
          seen = {} of ::String => ::String
          fields.each do |field|
            branch = field_type(field.with_nullable(false), "#{path}_#{valid_name(field.name)}")
            raise SchemaError.new("Union member #{field.name.inspect} is a union itself, which Avro does not allow") if branch.kind.union?
            next if branch.kind.null? && branches.any?(&.kind.null?)
            type = branch.fullname || branch.kind.avro_name
            if other = seen[type]?
              raise SchemaError.new("Union members #{other.inspect} and #{field.name.inspect} have the same Avro type #{type}")
            end
            seen[type] = field.name
            branches << branch
          end
          raise SchemaError.new("Avro has no union without types") if branches.empty?
          branches.unshift(Schema.null) if fields.any?(&.nullable?) && branches.none?(&.kind.null?)
          Schema.union(branches)
        end

        private def timestamp(dt : Arrow::DataType) : Schema
          local = dt.timezone.nil?
          case dt.time_unit || Arrow::TimeUnit::Microsecond
          when .millisecond? then local ? Schema.local_timestamp_millis : Schema.timestamp_millis
          when .nanosecond?  then local ? Schema.local_timestamp_nanos : Schema.timestamp_nanos
          else                    local ? Schema.local_timestamp_micros : Schema.timestamp_micros
          end
        end

        private def duration(dt : Arrow::DataType) : Schema
          unit = case dt.time_unit || Arrow::TimeUnit::Nanosecond
                 in .second?      then "seconds"
                 in .millisecond? then "millis"
                 in .microsecond? then "micros"
                 in .nanosecond?  then "nanos"
                 end
          Schema.long("arrow.duration-#{unit}")
        end

        # Avro maps have string keys only. Others are arrays of entries, a
        # convention of Apache Iceberg.
        private def map(dt : Arrow::DataType, path : ::String) : Schema
          key = dt.map_key_type
          key = key.dict_value_type if key.dictionary?
          value = dt.child_field(1)
          return Schema.map(field_type(value, "#{path}_value")) if key.kind.utf8_view?
          name = unique(@names, "#{path}_entry")
          entry = Schema.record(name, [
            Field.new("key", field_type(dt.child_field(0).with_nullable(false), "#{name}_key")),
            Field.new("value", field_type(value, "#{name}_value")),
          ], namespace: @namespace)
          Schema.array(entry, logical_type: "map")
        end

        private def unique(used : Set(::String), name : ::String) : ::String
          candidate = name
          suffix = 2
          until used.add?(candidate)
            candidate = "#{name}_#{suffix}"
            suffix += 1
          end
          candidate
        end

        private def valid_name?(name : ::String) : Bool
          name.each_char_with_index do |char, i|
            return false unless char == '_' || char.ascii_letter? || (i > 0 && char.ascii_number?)
          end
          true
        end

        # Avro names consist of ASCII letters, digits, and underscores.
        private def valid_name(name : ::String) : ::String
          return "_" if name.empty?
          return name if valid_name?(name)
          ::String.build do |io|
            name.each_char_with_index do |char, i|
              if char == '_' || char.ascii_letter? || (i > 0 && char.ascii_number?)
                io << char
              elsif char.ascii_number?
                io << '_' << char
              else
                io << "_x" << char.ord.to_s(16, upcase: true)
              end
            end
          end
        end
      end
    end
  end
end
