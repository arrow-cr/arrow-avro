require "arrow-schema"
require "./codec"

module Arrow
  module Avro
    # :nodoc:
    # Arrow types to choose for the Avro types that have several.
    struct TypeOptions
      # Whether arrays, maps, records, and unions are read as JSON text.
      getter? nested_as_json : Bool
      getter? unions_as_json : Bool
      getter? enums_as_dictionary : Bool
      getter? uuids_as_text : Bool

      def initialize(
        @nested_as_json : Bool = false,
        unions_as_json : Bool = false,
        @enums_as_dictionary : Bool = false,
        @uuids_as_text : Bool = false,
      )
        @unions_as_json = unions_as_json || @nested_as_json
      end
    end

    # :nodoc:
    # How the values of one Avro schema are read into one Arrow column.
    class ColumnPlan
      enum Kind : UInt8
        Null
        Boolean
        Int32
        Int64
        Float32
        Float64
        String
        Bytes
        Fixed
        # A large fixed value, read as one of variable size.
        FixedView
        # A UUID in its text form.
        UuidText
        Enum
        # The index of an enum symbol in a dictionary of all symbols.
        EnumIndex
        DecimalBytes
        DecimalFixed
        Decimal256Bytes
        Decimal256Fixed
        Duration
        Struct
        List
        Map
        # A union of more than one type besides null.
        Union
        # Read as text, for lack of an Arrow type.
        Text
      end

      # Deeper values are read as text.
      MAX_NESTING = 100
      # Unions of more types are read as text, because type ids are at most 127.
      MAX_MEMBERS = 128
      # Larger `fixed` values are read as `BinaryView`, because a null of a type of
      # fixed size takes as much memory as a value.
      MAX_FIXED_SIZE = 64 * 1024
      # Most memory that a single row of a file may need, whatever it holds.
      MAX_ROW_WIDTH = 1_i64 << 30
      # Most bytes of enum symbols that are read into dictionaries, counting an enum
      # for each column.
      MAX_SYMBOL_BYTES = 64_i64 * 1024 * 1024
      # Most columns, counting nested ones, that a schema may describe.
      MAX_COLUMNS = 100_000

      getter kind : Kind
      getter data_type : Arrow::DataType
      getter? nullable : Bool
      # Number of branches of the union around the value, or 0.
      getter branches : Int32
      # Branch that is null, or -1.
      getter null_branch : Int32
      # Schema of the value, without the union.
      getter schema : Schema
      getter children : ::Array(ColumnPlan)
      # Least number of bytes a value occupies in a file.
      getter min_width : Int64
      # Bytes of column buffers per value, without those of list items and union members.
      getter slot_width : Int64
      # Bytes of column buffers that a value may need at once, with those of the first
      # list item and of each union member.
      getter reserved_width : Int64
      # Sums of the `#min_width` and `#slot_width` of `#children`.
      getter items_min_width : Int64
      getter items_slot_width : Int64

      def initialize(
        @kind : Kind,
        @data_type : Arrow::DataType,
        @schema : Schema,
        @nullable : Bool = false,
        @branches : Int32 = 0,
        @null_branch : Int32 = -1,
        @children : ::Array(ColumnPlan) = [] of ColumnPlan,
        min_width : Int64 = 1_i64,
        @slot_width : Int64 = 8_i64,
      )
        @reserved_width = @kind.struct? ? 0_i64 : @slot_width
        @children.each { |child| @reserved_width += child.reserved_width }
        @items_min_width = @children.sum(0_i64, &.min_width)
        @items_slot_width = @children.sum(0_i64, &.slot_width)
        @min_width = @branches == 0 ? min_width : @null_branch >= 0 ? 1_i64 : min_width + 1
      end

      def fixed_size : Int32
        @schema.fixed_size
      end

      # Returns the field of this column. With `nullable`, it is one whatever the schema says.
      def field(name : ::String, nullable : Bool = false) : Arrow::Field
        Arrow::Field.new(name, @data_type, nullable: nullable || nullable?, metadata: ArrowSchemaMapper.field_metadata(self))
      end

      # Creates the plan of `schema`.
      def self.create(schema : Schema, types : TypeOptions = TypeOptions.new) : ColumnPlan
        Builder.new(types).build(schema)
      end

      # Creates the plans of the columns of a file: the fields of a record, or a value
      # of another type.
      def self.of_root(schema : Schema, types : TypeOptions = TypeOptions.new) : ::Array(ColumnPlan)
        builder = Builder.new(types)
        plans = schema.kind.record? ? builder.build_fields(schema) : [builder.build(schema)]
        width = plans.sum(0_i64, &.reserved_width)
        raise SchemaError.new("Rows of the Avro schema need #{width} bytes, more than #{MAX_ROW_WIDTH}") if width > MAX_ROW_WIDTH
        plans
      end

      private struct Union
        getter value : Schema
        getter branches : Int32
        getter null_branch : Int32

        def initialize(@value : Schema, @branches : Int32 = 0, @null_branch : Int32 = -1)
        end
      end

      private class Builder
        # Records around the current value.
        @records = [] of Schema
        @columns = 0
        @depth = 0
        @symbol_bytes = 0_i64

        def initialize(@types : TypeOptions)
        end

        def build_fields(record : Schema) : ::Array(ColumnPlan)
          @records << record
          record.fields.map { |field| build(field.schema) }
        ensure
          @records.pop
        end

        def build(schema : Schema) : ColumnPlan
          @columns += 1
          raise SchemaError.new("Avro schema has more than #{MAX_COLUMNS} columns") if @columns > MAX_COLUMNS
          union = unwrap(schema)
          return text(schema) if union.nil? && (@types.unions_as_json? || @depth >= MAX_NESTING || !(2 <= schema.branches.size <= MAX_MEMBERS))
          @depth += 1
          begin
            union ? build_value(union) : build_members(schema)
          ensure
            @depth -= 1
          end
        end

        # Returns the type inside a union of one type and null, or `nil` for a
        # union of several.
        private def unwrap(schema : Schema) : Union?
          return Union.new(schema) unless schema.kind.union?
          branches = schema.branches
          case branches.size
          when 1 then Union.new(branches[0], 1)
          when 2
            null = schema.null_branch_index
            Union.new(branches[1 - null], 2, null) if null
          end
        end

        # The members of the Arrow union are the branches, null included, and their
        # type ids the indices of the branches.
        private def build_members(schema : Schema) : ColumnPlan
          children = schema.branches.map { |branch| build(branch) }
          names = Set(::String).new
          fields = children.map_with_index do |child, i|
            branch = schema.branches[i]
            name = branch.name || branch.kind.avro_name
            name = branch.fullname || name unless names.add?(name)
            child.field(name)
          end
          nullable = schema.branches.any?(&.kind.null?)
          ColumnPlan.new(:union, Arrow::DataType.union(fields, Arrow::UnionMode::Dense), schema, nullable, children: children,
            slot_width: 5_i64)
        end

        private def text(schema : Schema) : ColumnPlan
          nullable = schema.kind.union? && schema.branches.any?(&.kind.null?)
          width = schema.zero_width? ? 0_i64 : 1_i64
          ColumnPlan.new(:text, Arrow::DataType.utf8_view, schema, nullable, min_width: width, slot_width: 16_i64)
        end

        private def build_value(union : Union) : ColumnPlan
          schema = union.value
          case schema.kind
          when .null?
            ColumnPlan.new(:null, Arrow::DataType.null, schema, true, union.branches, union.null_branch, min_width: 0_i64, slot_width: 0_i64)
          when .boolean?
            leaf(union, :boolean, Arrow::DataType.boolean, slot: 1)
          when .int?
            leaf(union, :int32, int_type(schema.logical_type), slot: 4)
          when .long?
            leaf(union, :int64, long_type(schema.logical_type))
          when .float?
            leaf(union, :float32, Arrow::DataType.float32, width: 4, slot: 4)
          when .double?
            leaf(union, :float64, Arrow::DataType.float64, width: 8)
          when .string?
            if schema.logical_type == "uuid" && !@types.uuids_as_text?
              leaf(union, :uuid_text, Arrow::DataType.fixed_size_binary(16), slot: 16)
            else
              leaf(union, :string, Arrow::DataType.utf8_view, slot: 16)
            end
          when .enum?
            if @types.enums_as_dictionary?
              count_symbols(schema)
              leaf(union, :enum_index, Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.utf8_view), slot: 4)
            else
              leaf(union, :enum, Arrow::DataType.utf8_view, slot: 16)
            end
          when .bytes?
            if ArrowSchemaMapper.decimal128?(schema)
              leaf(union, :decimal_bytes, decimal_type(schema), slot: 16)
            elsif ArrowSchemaMapper.decimal256?(schema)
              leaf(union, :decimal256_bytes, decimal_type(schema), slot: 32)
            else
              leaf(union, :bytes, Arrow::DataType.binary_view, slot: 16)
            end
          when .fixed?
            build_fixed(union)
          else
            build_nested(union) || text_of(union)
          end
        end

        private def leaf(union : Union, kind : Kind, type : Arrow::DataType, width : Int = 1, slot : Int = 8) : ColumnPlan
          ColumnPlan.new(kind, type, union.value, union.null_branch >= 0, union.branches, union.null_branch,
            min_width: width.to_i64, slot_width: slot.to_i64)
        end

        private def text_of(union : Union) : ColumnPlan
          leaf(union, :text, Arrow::DataType.utf8_view, width: union.value.zero_width? ? 0 : 1, slot: 16)
        end

        private def build_fixed(union : Union) : ColumnPlan
          schema = union.value
          size = schema.fixed_size
          if ArrowSchemaMapper.decimal128?(schema)
            leaf(union, :decimal_fixed, decimal_type(schema), width: size, slot: 16)
          elsif ArrowSchemaMapper.decimal256?(schema)
            leaf(union, :decimal256_fixed, decimal_type(schema), width: size, slot: 32)
          elsif schema.logical_type == "duration" && size == 12
            leaf(union, :duration, Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano), width: size, slot: 16)
          elsif size > MAX_FIXED_SIZE
            leaf(union, :fixed_view, Arrow::DataType.binary_view, width: size, slot: 16)
          else
            leaf(union, :fixed, Arrow::DataType.fixed_size_binary(size), width: size, slot: size)
          end
        end

        private def count_symbols(schema : Schema) : Nil
          @symbol_bytes += schema.symbols.sum(0_i64) { |symbol| symbol.bytesize + 16 }
          return if @symbol_bytes <= MAX_SYMBOL_BYTES
          raise SchemaError.new("Avro enums have too many symbols to be read as dictionaries")
        end

        private def decimal_type(schema : Schema) : Arrow::DataType
          Arrow::DataType.decimal(schema.precision || 38, schema.scale || 0)
        end

        private def int_type(logical_type : ::String?) : Arrow::DataType
          case logical_type
          when "date"        then Arrow::DataType.date32
          when "time-millis" then Arrow::DataType.time32(Arrow::TimeUnit::Millisecond)
          else                    Arrow::DataType.int32
          end
        end

        private def long_type(logical_type : ::String?) : Arrow::DataType
          case logical_type
          when "timestamp-millis"       then Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "UTC")
          when "timestamp-micros"       then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")
          when "timestamp-nanos"        then Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC")
          when "local-timestamp-millis" then Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond)
          when "local-timestamp-micros" then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)
          when "local-timestamp-nanos"  then Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
          when "time-micros"            then Arrow::DataType.time64(Arrow::TimeUnit::Microsecond)
          when "arrow.time-nanos"       then Arrow::DataType.time64(Arrow::TimeUnit::Nanosecond)
          when "arrow.duration-seconds" then Arrow::DataType.duration(Arrow::TimeUnit::Second)
          when "arrow.duration-millis"  then Arrow::DataType.duration(Arrow::TimeUnit::Millisecond)
          when "arrow.duration-micros"  then Arrow::DataType.duration(Arrow::TimeUnit::Microsecond)
          when "arrow.duration-nanos"   then Arrow::DataType.duration(Arrow::TimeUnit::Nanosecond)
          else                               Arrow::DataType.int64
          end
        end

        private def build_nested(union : Union) : ColumnPlan?
          schema = union.value
          return if @types.nested_as_json? || @depth > MAX_NESTING
          case schema.kind
          when .record?
            return if @records.any?(&.same?(schema))
            children = build_fields(schema)
            fields = schema.fields.map_with_index { |field, i| children[i].field(ArrowSchemaMapper.arrow_name(field)) }
            nested(union, :struct, Arrow::DataType.struct_type(fields), children,
              width: children.sum(0_i64, &.min_width), slot: children.sum(0_i64, &.slot_width))
          when .array?
            items = schema.items.not_nil!
            if schema.logical_type == "map" && (entry = map_entry(items))
              build_map(union, build(entry.fields[0].schema), build(entry.fields[1].schema))
            else
              item = build(items)
              nested(union, :list, Arrow::DataType.list(item.field("item")), [item])
            end
          when .map?
            build_map(union, build(Schema.string), build(schema.values.not_nil!))
          end
        end

        private def nested(union : Union, kind : Kind, type : Arrow::DataType, children : ::Array(ColumnPlan), width : Int64 = 1_i64, slot : Int64 = 4_i64) : ColumnPlan
          ColumnPlan.new(kind, type, union.value, union.null_branch >= 0, union.branches, union.null_branch, children,
            min_width: width, slot_width: slot)
        end

        private def build_map(union : Union, key : ColumnPlan, value : ColumnPlan) : ColumnPlan
          nested(union, :map, Arrow::DataType.map(key.field("key"), value.field("value")), [key, value])
        end

        # Returns the item record of an array that stores a map with keys that are
        # not strings, a convention of Apache Iceberg.
        private def map_entry(items : Schema) : Schema?
          return unless items.kind.record? && items.fields.size == 2
          return unless items.fields[0].name == "key" && items.fields[1].name == "value"
          items unless items.fields[0].schema.kind.union? || @records.any?(&.same?(items))
        end
      end
    end
  end
end
