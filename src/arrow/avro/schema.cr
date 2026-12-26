require "json"

module Arrow
  module Avro
    # Base exception for all Apache Avro errors raised by `Arrow::Avro`.
    class Error < Arrow::Error
    end

    # Raised when parsing, constructing, or mapping an invalid Avro schema.
    class SchemaError < Error
    end

    # Raised when binary encoding, decoding, OCF framing, or block compression fails.
    class CodecError < Error
    end

    # Raised when Avro writer-to-reader schema resolution or default materialization fails.
    class ResolutionError < Error
    end

    # Avro 1.11 schema type discriminants covering all 8 primitive and 6 complex types.
    #
    # ```
    # kind = Arrow::Avro::TypeKind::Long
    # kind.avro_name  # => "long"
    # kind.primitive? # => true
    # ```
    enum TypeKind : UInt8
      # Avro `null` primitive type (no value).
      Null
      # Avro `boolean` primitive type.
      Boolean
      # Avro 32-bit signed integer (`int`) primitive type.
      Int
      # Avro 64-bit signed integer (`long`) primitive type.
      Long
      # Avro 32-bit IEEE 754 floating-point (`float`) primitive type.
      Float
      # Avro 64-bit IEEE 754 floating-point (`double`) primitive type.
      Double
      # Avro arbitrary-length byte sequence (`bytes`) primitive type.
      Bytes
      # Avro UTF-8 character sequence (`string`) primitive type.
      String
      # Avro fixed-length byte sequence (`fixed`) named type.
      Fixed
      # Avro named enumeration (`enum`) type.
      Enum
      # Avro homogeneous array (`array`) complex type.
      Array
      # Avro string-keyed map (`map`) complex type.
      Map
      # Avro tagged union (`union`) complex type.
      Union
      # Avro named record (`record`) complex type.
      Record

      # Returns the canonical Avro JSON schema type name (e.g. `"long"`, `"record"`).
      def avro_name : ::String
        case self
        when .null?    then "null"
        when .boolean? then "boolean"
        when .int?     then "int"
        when .long?    then "long"
        when .float?   then "float"
        when .double?  then "double"
        when .bytes?   then "bytes"
        when .string?  then "string"
        when .fixed?   then "fixed"
        when .enum?    then "enum"
        when .array?   then "array"
        when .map?     then "map"
        when .union?   then "union"
        when .record?  then "record"
        else                raise SchemaError.new("Unknown Avro TypeKind: #{self}")
        end
      end

      # Returns `true` if this kind is one of the 8 Avro primitive types.
      def primitive? : Bool
        null? || boolean? || int? || long? || float? || double? || bytes? || string?
      end
    end

    # A single field inside an Avro `record` schema.
    #
    # ```
    # field = Arrow::Avro::Field.new(
    #   "currency",
    #   Arrow::Avro::Schema.string,
    #   default: JSON::Any.new("USD"),
    #   has_default: true,
    #   aliases: ["ccy"],
    # )
    # field.matches_name?("ccy") # => true
    # ```
    class Field
      # Field name within its enclosing record.
      getter name : ::String
      # Avro `Schema` describing this field's value type.
      getter schema : Schema
      # Optional human-readable documentation string for the field.
      getter doc : ::String?
      # JSON default value for schema resolution (meaningful when `#has_default?` is `true`).
      getter default : JSON::Any?
      # Returns `true` if an explicit `default` value (including JSON `null`) was defined.
      getter? has_default : Bool
      # Alternate field names matched during writer-to-reader schema resolution.
      getter aliases : ::Array(::String)
      # Optional Avro sort order (`"ascending"`, `"descending"`, or `"ignore"`).
      getter order : ::String?
      # Any custom non-reserved JSON properties preserved from the field definition.
      getter extra_props : Hash(::String, JSON::Any)?

      # Creates a record `Field` with `name`, `schema`, and optional Avro metadata.
      def initialize(
        @name : ::String,
        @schema : Schema,
        @doc : ::String? = nil,
        @default : JSON::Any? = nil,
        @has_default : Bool = false,
        @aliases : ::Array(::String) = [] of ::String,
        @order : ::String? = nil,
        @extra_props : Hash(::String, JSON::Any)? = nil,
      )
      end

      # Returns `true` if `writer_name` matches `#name` or any entry in `#aliases`.
      def matches_name?(writer_name : ::String) : Bool
        @name == writer_name || @aliases.includes?(writer_name)
      end

      # Serializes this field definition into `json` using `enclosing_ns` and
      # `seen` to emit compact named type references.
      def to_json(json : JSON::Builder, enclosing_ns : ::String? = nil, seen : Set(::String) = Set(::String).new) : Nil
        json.object do
          json.field "name", @name
          json.field "type" do
            @schema.to_json(json, enclosing_ns, seen)
          end
          if d = @doc
            json.field "doc", d
          end
          if @has_default
            json.field "default" do
              if dv = @default
                dv.to_json(json)
              else
                json.null
              end
            end
          end
          unless @aliases.empty?
            json.field "aliases", @aliases
          end
          if o = @order
            json.field "order", o
          end
          if ep = @extra_props
            ep.each do |k, v|
              json.field k do
                v.to_json(json)
              end
            end
          end
        end
      end

      # Returns `true` if `other` has the same name, schema, default, and aliases.
      def ==(other : Field) : Bool
        same_as?(other, Set({UInt64, UInt64}).new)
      end

      protected def same_as?(other : Field, compared : Set({UInt64, UInt64})) : Bool
        @name == other.name &&
          @has_default == other.has_default? &&
          @default == other.default &&
          @aliases == other.aliases &&
          @schema.same_as?(other.schema, compared)
      end
    end

    # Apache Avro 1.11 Schema representation supporting all primitive, complex,
    # named, and logical types (`date`, `timestamp-millis`, `timestamp-micros`,
    # `uuid`, `decimal`).
    #
    # ```
    # schema = Arrow::Avro::Schema.record("Event", [
    #   Arrow::Avro::Field.new("id", Arrow::Avro::Schema.long),
    #   Arrow::Avro::Field.new("tag", Arrow::Avro::Schema.nullable(Arrow::Avro::Schema.string)),
    # ], namespace: "com.example")
    # schema.fullname # => "com.example.Event"
    #
    # parsed = Arrow::Avro::Schema.parse(schema.to_json)
    # parsed == schema # => true
    # ```
    class Schema
      # Deepest nesting of JSON arrays and objects in the text of a schema.
      MAX_JSON_NESTING = 4_000

      # Discriminant identifying which Avro type this schema represents.
      getter kind : TypeKind
      # Short name for named types (`record`, `enum`, `fixed`), or `nil` for unnamed types.
      getter name : ::String?
      # Namespace for named types, or `nil` if unqualified.
      getter namespace : ::String?
      # Optional human-readable documentation string for `record` or `enum` schemas.
      getter doc : ::String?
      # Alternate names for named types used during schema resolution.
      getter aliases : ::Array(::String)
      # Ordered fields for `record` schemas (empty for non-records).
      getter fields : ::Array(Field)
      # Ordered symbol names for `enum` schemas (empty for non-enums).
      getter symbols : ::Array(::String)
      # Optional fallback symbol for `enum` schema evolution.
      getter default_symbol : ::String?
      # Byte width for `fixed` schemas (`0` for non-fixed types).
      getter fixed_size : Int32
      # Element schema for `array` types, or `nil` otherwise.
      getter items : Schema?
      # Value schema for `map` types, or `nil` otherwise.
      getter values : Schema?
      # Member schemas for `union` types (empty for non-unions).
      getter branches : ::Array(Schema)
      # Optional Avro logical type annotation (e.g. `"date"`, `"timestamp-micros"`, `"decimal"`).
      getter logical_type : ::String?
      # Total decimal digit precision for `decimal` logical types.
      getter precision : Int32?
      # Fractional decimal scale for `decimal` logical types.
      getter scale : Int32?
      # Any custom non-reserved JSON properties preserved from the schema object.
      getter extra_props : Hash(::String, JSON::Any)?

      # Creates a `Schema` directly from its raw structural fields.
      #
      # Prefer the convenience constructors (`.record`, `.array`, `.nullable`,
      # `.decimal`, `.parse`, etc.) for validated schema construction.
      def initialize(
        @kind : TypeKind,
        @name : ::String? = nil,
        @namespace : ::String? = nil,
        @doc : ::String? = nil,
        @aliases : ::Array(::String) = [] of ::String,
        @fields : ::Array(Field) = [] of Field,
        @symbols : ::Array(::String) = [] of ::String,
        @default_symbol : ::String? = nil,
        @fixed_size : Int32 = 0,
        @items : Schema? = nil,
        @values : Schema? = nil,
        @branches : ::Array(Schema) = [] of Schema,
        @logical_type : ::String? = nil,
        @precision : Int32? = nil,
        @scale : Int32? = nil,
        @extra_props : Hash(::String, JSON::Any)? = nil,
      )
      end

      # --- Convenience Constructors ---

      # Returns an Avro `null` primitive schema.
      def self.null : Schema
        new(TypeKind::Null)
      end

      # Returns an Avro `boolean` primitive schema.
      def self.boolean : Schema
        new(TypeKind::Boolean)
      end

      # Returns an Avro `int` primitive schema with optional `logical_type`.
      def self.int(logical_type : ::String? = nil) : Schema
        new(TypeKind::Int, logical_type: logical_type)
      end

      # Returns an Avro `long` primitive schema with optional `logical_type`.
      def self.long(logical_type : ::String? = nil) : Schema
        new(TypeKind::Long, logical_type: logical_type)
      end

      # Returns an Avro `float` primitive schema.
      def self.float : Schema
        new(TypeKind::Float)
      end

      # Returns an Avro `double` primitive schema.
      def self.double : Schema
        new(TypeKind::Double)
      end

      # Returns an Avro `bytes` primitive schema with optional logical type metadata.
      def self.bytes(logical_type : ::String? = nil, precision : Int32? = nil, scale : Int32? = nil) : Schema
        new(TypeKind::Bytes, logical_type: logical_type, precision: precision, scale: scale)
      end

      # Returns an Avro `string` primitive schema with optional `logical_type`.
      def self.string(logical_type : ::String? = nil) : Schema
        new(TypeKind::String, logical_type: logical_type)
      end

      # Returns an Avro `date` logical type schema (`int` days since Unix epoch).
      def self.date : Schema
        new(TypeKind::Int, logical_type: "date")
      end

      # Returns an Avro `timestamp-millis` logical type schema (`long` milliseconds since Unix epoch).
      def self.timestamp_millis : Schema
        new(TypeKind::Long, logical_type: "timestamp-millis")
      end

      # Returns an Avro `timestamp-micros` logical type schema (`long` microseconds since Unix epoch).
      def self.timestamp_micros : Schema
        new(TypeKind::Long, logical_type: "timestamp-micros")
      end

      # Creates a `long` schema with `logicalType: "timestamp-nanos"`.
      def self.timestamp_nanos : Schema
        new(TypeKind::Long, logical_type: "timestamp-nanos")
      end

      # Creates a `long` schema with `logicalType: "local-timestamp-millis"`, a
      # timestamp without a timezone.
      def self.local_timestamp_millis : Schema
        new(TypeKind::Long, logical_type: "local-timestamp-millis")
      end

      # Creates a `long` schema with `logicalType: "local-timestamp-micros"`, a
      # timestamp without a timezone.
      def self.local_timestamp_micros : Schema
        new(TypeKind::Long, logical_type: "local-timestamp-micros")
      end

      # Creates a `long` schema with `logicalType: "local-timestamp-nanos"`, a
      # timestamp without a timezone.
      def self.local_timestamp_nanos : Schema
        new(TypeKind::Long, logical_type: "local-timestamp-nanos")
      end

      # Creates an `int` schema with `logicalType: "time-millis"`.
      def self.time_millis : Schema
        new(TypeKind::Int, logical_type: "time-millis")
      end

      # Creates a `long` schema with `logicalType: "time-micros"`.
      def self.time_micros : Schema
        new(TypeKind::Long, logical_type: "time-micros")
      end

      # Creates a 12-byte `fixed` schema with `logicalType: "duration"`.
      def self.duration(name : ::String = "duration", namespace : ::String? = nil) : Schema
        fixed(name, 12, namespace: namespace, logical_type: "duration")
      end

      # Returns an Avro `uuid` logical type schema backed by `string`.
      def self.uuid : Schema
        new(TypeKind::String, logical_type: "uuid")
      end

      # Returns an Avro `decimal` logical type schema backed by `bytes` (default)
      # or `fixed` (when `fixed_name` and `fixed_size` are supplied).
      #
      # Raises `SchemaError` if `precision <= 0`, `scale` is outside `0..precision`,
      # or `fixed_name` is given without `fixed_size`.
      def self.decimal(precision : Int32, scale : Int32 = 0, fixed_name : ::String? = nil, fixed_size : Int32? = nil) : Schema
        raise SchemaError.new("Decimal precision must be > 0, got #{precision}") if precision <= 0
        raise SchemaError.new("Decimal scale must be in 0..#{precision}, got #{scale}") if scale < 0 || scale > precision
        if fn = fixed_name
          sz = fixed_size || raise SchemaError.new("Fixed decimal requires fixed_size")
          new(TypeKind::Fixed, name: fn, fixed_size: sz, logical_type: "decimal", precision: precision, scale: scale)
        else
          new(TypeKind::Bytes, logical_type: "decimal", precision: precision, scale: scale)
        end
      end

      # Returns an Avro `fixed` named schema of `size` bytes.
      #
      # Raises `SchemaError` if `size <= 0`.
      def self.fixed(
        name : ::String,
        size : Int32,
        namespace : ::String? = nil,
        aliases : ::Array(::String) = [] of ::String,
        logical_type : ::String? = nil,
        precision : Int32? = nil,
        scale : Int32? = nil,
      ) : Schema
        raise SchemaError.new("Fixed size must not be negative, got #{size}") if size < 0
        short, ns = split_name(name, namespace)
        new(TypeKind::Fixed, name: short, namespace: ns, aliases: aliases, fixed_size: size,
          logical_type: logical_type, precision: precision, scale: scale)
      end

      # Returns an Avro `enum` named schema with the given `symbols`.
      #
      # Raises `SchemaError` if `symbols` is empty or `default_symbol` is not in `symbols`.
      def self.enum(
        name : ::String,
        symbols : ::Array(::String),
        namespace : ::String? = nil,
        default_symbol : ::String? = nil,
        aliases : ::Array(::String) = [] of ::String,
        doc : ::String? = nil,
      ) : Schema
        raise SchemaError.new("Enum #{name} must define at least one symbol") if symbols.empty?
        if ds = default_symbol
          raise SchemaError.new("Enum default symbol #{ds.inspect} not in symbols") unless symbols.includes?(ds)
        end
        short, ns = split_name(name, namespace)
        new(TypeKind::Enum, name: short, namespace: ns, doc: doc, aliases: aliases, symbols: symbols, default_symbol: default_symbol)
      end

      # Returns an Avro `array` schema whose elements conform to `items`.
      def self.array(items : Schema, logical_type : ::String? = nil, extra_props : Hash(::String, JSON::Any)? = nil) : Schema
        new(TypeKind::Array, items: items, logical_type: logical_type, extra_props: extra_props)
      end

      # Returns an Avro `map` schema with string keys and values conforming to `values`.
      def self.map(values : Schema, extra_props : Hash(::String, JSON::Any)? = nil) : Schema
        new(TypeKind::Map, values: values, extra_props: extra_props)
      end

      # Returns an Avro `union` schema combining `branches`.
      #
      # Raises `SchemaError` if `branches` is empty.
      def self.union(branches : ::Array(Schema)) : Schema
        raise SchemaError.new("Union must have at least one branch") if branches.empty?
        new(TypeKind::Union, branches: branches)
      end

      # Wraps `inner` in a nullable union `["null", inner]`, returning `inner`
      # unchanged if it is already a union containing `null`.
      def self.nullable(inner : Schema) : Schema
        return inner if inner.kind.union? && inner.branches.any?(&.kind.null?)
        new(TypeKind::Union, branches: [Schema.null, inner])
      end

      # Returns an Avro `record` named schema containing `fields`.
      def self.record(
        name : ::String,
        fields : ::Array(Field),
        namespace : ::String? = nil,
        aliases : ::Array(::String) = [] of ::String,
        doc : ::String? = nil,
        extra_props : Hash(::String, JSON::Any)? = nil,
      ) : Schema
        short, ns = split_name(name, namespace)
        new(TypeKind::Record, name: short, namespace: ns, doc: doc, aliases: aliases, fields: fields, extra_props: extra_props)
      end

      # --- Naming Helpers ---

      # Returns the namespace-qualified fullname (`"namespace.Name"`) for named
      # types, or `nil` for unnamed types.
      def fullname : ::String?
        n = @name
        return nil unless n
        ns = @namespace
        if ns && !ns.empty? && !n.includes?('.')
          "#{ns}.#{n}"
        else
          n
        end
      end

      # Returns `#aliases` expanded with `#namespace` for unqualified alias names.
      def fullname_aliases : ::Array(::String)
        @aliases.map do |a|
          if a.includes?('.') || @namespace.nil? || @namespace.not_nil!.empty?
            a
          else
            "#{@namespace}.#{a}"
          end
        end
      end

      # Returns `true` if this named reader schema matches `writer` by unqualified
      # name (as the Avro specification requires for resolution) or `#fullname_aliases`.
      def matches_named?(writer : Schema) : Bool
        wf = writer.fullname
        rf = self.fullname
        return false unless wf && rf
        return true if wf == rf || wf.split('.').last == rf.split('.').last
        fullname_aliases.includes?(wf)
      end

      # Returns `true` if this schema is a 2-branch union with one `null` branch
      # and one non-null branch (e.g. `["null", "string"]`).
      def nullable_union? : Bool
        @kind.union? && @branches.size == 2 &&
          ((@branches[0].kind.null? && !@branches[1].kind.null?) ||
            (@branches[1].kind.null? && !@branches[0].kind.null?))
      end

      # Returns the non-null branch of a `#nullable_union?` schema, or `nil` otherwise.
      def non_null_branch : Schema?
        return nil unless nullable_union?
        @branches[0].kind.null? ? @branches[1] : @branches[0]
      end

      # Returns the zero-based index of the `null` branch if this is a union
      # containing `null`, or `nil` otherwise.
      def null_branch_index : Int32?
        return nil unless @kind.union?
        @branches.index(&.kind.null?)
      end

      # Finds and returns the record `Field` named `name`, or `nil` if not found.
      def field(name : ::String) : Field?
        @fields.find { |f| f.name == name }
      end

      # --- Parsing (Avro 1.11 JSON Schema) ---

      # Parses an Avro 1.11 JSON schema string into a `Schema`.
      #
      # Raises `SchemaError` if `json_str` is invalid JSON or violates Avro schema rules.
      #
      # ```
      # schema = Arrow::Avro::Schema.parse(%({"type":"record","name":"Ping","fields":[{"name":"seq","type":"int"}]}))
      # schema.fullname # => "Ping"
      # ```
      #
      # Types in `named` may be referred to by their full names. Those that are
      # defined in `json_str` are added to it.
      def self.parse(json_str : ::String, named : Hash(::String, Schema) = {} of ::String => Schema) : Schema
        parser = JSON::Parser.new(json_str)
        parser.max_nesting = MAX_JSON_NESTING
        any = parser.parse
        schema = from_json_any(any, nil, named)
        schema.check_expansion
        named.each_value(&.check_expansion)
        schema
      rescue ex : JSON::ParseException
        raise SchemaError.new("Invalid Avro schema JSON: #{ex.message}")
      rescue ex : OverflowError
        raise SchemaError.new("Avro schema attribute out of 32-bit range")
      end

      # Constructs a `Schema` from an already-parsed `JSON::Any` value, using
      # `enclosing_ns` for namespace inheritance and `named` to resolve named
      # type references.
      def self.from_json_any(
        any : JSON::Any,
        enclosing_ns : ::String? = nil,
        named : Hash(::String, Schema) = {} of ::String => Schema,
      ) : Schema
        raw = any.raw
        case raw
        when ::String
          resolve_type_string(raw, enclosing_ns, named)
        when ::Array(JSON::Any)
          branches = raw.map { |b| from_json_any(b, enclosing_ns, named) }
          branches.each do |b|
            raise SchemaError.new("Union cannot directly contain another union") if b.kind.union?
          end
          Schema.new(TypeKind::Union, branches: branches)
        when Hash(::String, JSON::Any)
          parse_object_schema(raw, enclosing_ns, named)
        else
          raise SchemaError.new("Unexpected JSON token in Avro schema: #{any.inspect}")
        end
      end

      private def self.resolve_type_string(
        type_str : ::String,
        enclosing_ns : ::String?,
        named : Hash(::String, Schema),
      ) : Schema
        case type_str
        when "null"    then Schema.null
        when "boolean" then Schema.boolean
        when "int"     then Schema.int
        when "long"    then Schema.long
        when "float"   then Schema.float
        when "double"  then Schema.double
        when "bytes"   then Schema.bytes
        when "string"  then Schema.string
        else
          full = qualify_name(type_str, enclosing_ns)
          if found = named[full]? || named[type_str]?
            found
          else
            raise SchemaError.new("Unknown Avro type reference: #{type_str.inspect}")
          end
        end
      end

      private RESERVED_OBJ_KEYS = Set{
        "type", "name", "namespace", "doc", "aliases", "fields",
        "symbols", "default", "size", "items", "values",
        "logicalType", "precision", "scale",
      }

      private RESERVED_FIELD_KEYS = Set{
        "name", "type", "doc", "default", "aliases", "order",
      }

      private def self.parse_object_schema(
        obj : Hash(::String, JSON::Any),
        enclosing_ns : ::String?,
        named : Hash(::String, Schema),
      ) : Schema
        type_any = obj["type"]? || raise SchemaError.new("Schema object missing required \"type\" field")
        type_str = type_any.as_s?
        logical_type = obj["logicalType"]?.try(&.as_s?)
        precision = obj["precision"]?.try(&.as_i?)
        scale = obj["scale"]?.try(&.as_i?)
        extra = extract_extra(obj, RESERVED_OBJ_KEYS)
        unless type_str
          inner = from_json_any(type_any, enclosing_ns, named)
          return inner if logical_type.nil? && extra.nil? || inner.kind.union? || inner.name
          scale ||= 0 if logical_type == "decimal"
          return inner.with_attributes(logical_type, precision, scale, extra)
        end

        case type_str
        when "null", "boolean", "int", "long", "float", "double", "bytes", "string"
          kind = primitive_kind(type_str)
          if logical_type == "decimal"
            scale ||= 0
          end
          Schema.new(kind, logical_type: logical_type, precision: precision, scale: scale, extra_props: extra)
        when "array"
          items_any = obj["items"]? || raise SchemaError.new("Array schema missing \"items\"")
          items = from_json_any(items_any, enclosing_ns, named)
          Schema.new(TypeKind::Array, items: items, logical_type: logical_type, extra_props: extra)
        when "map"
          values_any = obj["values"]? || raise SchemaError.new("Map schema missing \"values\"")
          values = from_json_any(values_any, enclosing_ns, named)
          Schema.new(TypeKind::Map, values: values, logical_type: logical_type, extra_props: extra)
        when "fixed"
          raw_name = obj["name"]?.try(&.as_s?) || raise SchemaError.new("Fixed schema missing \"name\"")
          explicit_ns = obj["namespace"]?.try(&.as_s?)
          short, ns = resolve_named(raw_name, explicit_ns, enclosing_ns)
          size = obj["size"]?.try(&.as_i?) || raise SchemaError.new("Fixed schema #{raw_name} missing \"size\"")
          raise SchemaError.new("Fixed schema #{raw_name} size must not be negative") if size < 0
          aliases = parse_aliases(obj["aliases"]?)
          if logical_type == "decimal"
            scale ||= 0
          end
          s = Schema.new(
            TypeKind::Fixed,
            name: short,
            namespace: ns,
            doc: obj["doc"]?.try(&.as_s?),
            aliases: aliases,
            fixed_size: size,
            logical_type: logical_type,
            precision: precision,
            scale: scale,
            extra_props: extra,
          )
          register_named(s, named)
          s
        when "enum"
          raw_name = obj["name"]?.try(&.as_s?) || raise SchemaError.new("Enum schema missing \"name\"")
          explicit_ns = obj["namespace"]?.try(&.as_s?)
          short, ns = resolve_named(raw_name, explicit_ns, enclosing_ns)
          doc = obj["doc"]?.try(&.as_s?)
          aliases = parse_aliases(obj["aliases"]?)
          sym_arr = obj["symbols"]?.try(&.as_a?) || raise SchemaError.new("Enum schema #{raw_name} missing \"symbols\"")
          symbols = sym_arr.map { |x| x.as_s? || raise SchemaError.new("Enum symbol must be string") }
          raise SchemaError.new("Enum #{raw_name} must have at least one symbol") if symbols.empty?
          default_sym = obj["default"]?.try(&.as_s?)
          s = Schema.new(
            TypeKind::Enum,
            name: short,
            namespace: ns,
            doc: doc,
            aliases: aliases,
            symbols: symbols,
            default_symbol: default_sym,
            logical_type: logical_type,
            extra_props: extra,
          )
          register_named(s, named)
          s
        when "record", "error"
          raw_name = obj["name"]?.try(&.as_s?) || raise SchemaError.new("Record schema missing \"name\"")
          explicit_ns = obj["namespace"]?.try(&.as_s?)
          short, ns = resolve_named(raw_name, explicit_ns, enclosing_ns)
          doc = obj["doc"]?.try(&.as_s?)
          aliases = parse_aliases(obj["aliases"]?)
          fields_arr = obj["fields"]?.try(&.as_a?) || raise SchemaError.new("Record schema #{raw_name} missing \"fields\"")

          # Pre-register record before parsing fields to support recursive record definitions
          rec_fields = [] of Field
          s = Schema.new(
            TypeKind::Record,
            name: short,
            namespace: ns,
            doc: doc,
            aliases: aliases,
            fields: rec_fields,
            logical_type: logical_type,
            extra_props: extra,
          )
          register_named(s, named)

          fields_arr.each do |f_any|
            f_obj = f_any.as_h? || raise SchemaError.new("Record field must be a JSON object")
            f_name = f_obj["name"]?.try(&.as_s?) || raise SchemaError.new("Record field missing \"name\"")
            f_type_any = f_obj["type"]? || raise SchemaError.new("Record field #{f_name} missing \"type\"")
            f_schema = from_json_any(f_type_any, ns, named)
            f_doc = f_obj["doc"]?.try(&.as_s?)
            has_def = f_obj.has_key?("default")
            f_def = has_def ? f_obj["default"] : nil
            f_aliases = parse_aliases(f_obj["aliases"]?)
            f_order = f_obj["order"]?.try(&.as_s?)
            f_extra = extract_extra(f_obj, RESERVED_FIELD_KEYS)
            rec_fields << Field.new(
              name: f_name,
              schema: f_schema,
              doc: f_doc,
              default: f_def,
              has_default: has_def,
              aliases: f_aliases,
              order: f_order,
              extra_props: f_extra,
            )
          end
          s
        else
          # Could be a named type reference inside {"type": "MyRecord"}
          resolve_type_string(type_str, enclosing_ns, named)
        end
      end

      private def self.primitive_kind(s : ::String) : TypeKind
        case s
        when "null"    then TypeKind::Null
        when "boolean" then TypeKind::Boolean
        when "int"     then TypeKind::Int
        when "long"    then TypeKind::Long
        when "float"   then TypeKind::Float
        when "double"  then TypeKind::Double
        when "bytes"   then TypeKind::Bytes
        when "string"  then TypeKind::String
        else                raise SchemaError.new("Unknown primitive Avro type: #{s.inspect}")
        end
      end

      private def self.split_name(raw_name : ::String, explicit_ns : ::String?) : {::String, ::String?}
        if dot = raw_name.rindex('.')
          {raw_name[(dot + 1)..], raw_name[0...dot]}
        else
          ns = (explicit_ns && !explicit_ns.empty?) ? explicit_ns : nil
          {raw_name, ns}
        end
      end

      private def self.resolve_named(raw_name : ::String, explicit_ns : ::String?, enclosing_ns : ::String?) : {::String, ::String?}
        if dot = raw_name.rindex('.')
          {raw_name[(dot + 1)..], raw_name[0...dot]}
        elsif !explicit_ns.nil?
          {raw_name, explicit_ns.empty? ? nil : explicit_ns}
        else
          {raw_name, enclosing_ns}
        end
      end

      private def self.qualify_name(name : ::String, enclosing_ns : ::String?) : ::String
        return name if name.includes?('.') || enclosing_ns.nil? || enclosing_ns.empty?
        "#{enclosing_ns}.#{name}"
      end

      private def self.register_named(schema : Schema, named : Hash(::String, Schema)) : Nil
        if fn = schema.fullname
          named[fn] = schema
        end
      end

      private def self.parse_aliases(any : JSON::Any?) : ::Array(::String)
        return [] of ::String unless any
        arr = any.as_a? || raise SchemaError.new("Aliases must be a JSON array")
        arr.map { |a| a.as_s? || raise SchemaError.new("Alias must be a string") }
      end

      private def self.extract_extra(obj : Hash(::String, JSON::Any), reserved : Set(::String)) : Hash(::String, JSON::Any)?
        extra : Hash(::String, JSON::Any)? = nil
        obj.each do |k, v|
          next if reserved.includes?(k)
          extra ||= {} of ::String => JSON::Any
          extra[k] = v
        end
        extra
      end

      # --- JSON Serialization ---

      # Most values one record may hold in nested records alone. Named types that are
      # used repeatedly let a short schema describe exponentially many.
      MAX_NESTED_VALUES = 100_000_i64

      @value_count : Int64? = nil
      @zero_width : Bool? = nil

      # :nodoc:
      # Number of values of a datum, without the content of unions, arrays, and maps.
      protected def value_count : Int64
        @value_count || begin
          @value_count = 1_i64 # ends the recursion of a record that contains itself
          @value_count = @fields.reduce(1_i64) { |sum, field| Math.min(sum + field.schema.value_count, MAX_NESTED_VALUES + 1) }
        end
      end

      protected def check_expansion : Nil
        return if value_count <= MAX_NESTED_VALUES
        raise SchemaError.new("Avro schema #{fullname} holds more than #{MAX_NESTED_VALUES} nested values")
      end

      # Returns `true` if no value of this schema occupies any bytes.
      def zero_width? : Bool
        cached = @zero_width
        return cached unless cached.nil?
        @zero_width = false # a record that contains itself has no finite value
        @zero_width = case @kind
                      when .null?   then true
                      when .fixed?  then @fixed_size == 0
                      when .record? then @fields.all?(&.schema.zero_width?)
                      else               false
                      end
      end

      # Serializes this schema to its JSON representation.
      #
      # Raises `SchemaError` if the schema is nested too deeply to be parsed again, or if
      # different types have the same full name.
      def to_json : ::String
        ::String.build { |io| write_json(io) }
      end

      # Raises if a full name belongs to different types, as all but the first one would
      # be written as references to that.
      protected def check_names(types : Hash(::String, Schema)) : Nil
        if fn = fullname
          if other = types[fn]?
            return if other == self
            raise SchemaError.new("Avro schema has different types named #{fn.inspect}")
          end
          types[fn] = self
        end
        @fields.each(&.schema.check_names(types))
        @branches.each(&.check_names(types))
        @items.try(&.check_names(types))
        @values.try(&.check_names(types))
      end

      private def write_json(io : IO) : Nil
        check_names({} of ::String => Schema)
        json = JSON::Builder.new(io)
        json.max_nesting = MAX_JSON_NESTING
        json.document { to_json(json) }
      rescue ex : JSON::Error
        raise SchemaError.new("Cannot serialize Avro schema: #{ex.message}")
      end

      # Writes this schema into `json`. Named types already written, listed in
      # `seen`, are written as references, and namespaces are written where they
      # differ from `enclosing_ns`.
      def to_json(json : JSON::Builder, enclosing_ns : ::String? = nil, seen : Set(::String) = Set(::String).new) : Nil
        if fn = fullname
          return json.string(fn) unless seen.add?(fn)
        elsif @kind.primitive? && @logical_type.nil? && @extra_props.nil?
          return json.string(@kind.avro_name)
        elsif @kind.union?
          return json.array { @branches.each(&.to_json(json, enclosing_ns, seen)) }
        end

        json.object do
          json.field "type", @kind.avro_name
          write_name(json, enclosing_ns)
          case @kind
          when .array?
            json.field("items") { @items.not_nil!.to_json(json, enclosing_ns, seen) }
          when .map?
            json.field("values") { @values.not_nil!.to_json(json, enclosing_ns, seen) }
          when .fixed?
            json.field "size", @fixed_size
          when .enum?
            json.field "symbols", @symbols
            @default_symbol.try { |symbol| json.field "default", symbol }
          when .record?
            json.field("fields") do
              json.array { @fields.each(&.to_json(json, @namespace, seen)) }
            end
          else
            # Primitive types have no attributes of their own.
          end
          @logical_type.try { |type| json.field "logicalType", type }
          @precision.try { |precision| json.field "precision", precision }
          @scale.try { |scale| json.field "scale", scale }
          write_extra(json)
        end
      end

      private def write_name(json : JSON::Builder, enclosing_ns : ::String?) : Nil
        name = @name || return
        json.field "name", name
        namespace = @namespace || ""
        json.field "namespace", namespace unless namespace == (enclosing_ns || "")
        @doc.try { |doc| json.field "doc", doc }
        json.field "aliases", @aliases unless @aliases.empty?
      end

      # Copy of an unnamed schema with the given attributes added.
      protected def with_attributes(
        logical_type : ::String?,
        precision : Int32?,
        scale : Int32?,
        extra_props : Hash(::String, JSON::Any)?,
      ) : Schema
        own = @extra_props
        Schema.new(
          @kind,
          items: @items,
          values: @values,
          logical_type: @logical_type || logical_type,
          precision: @precision || precision,
          scale: @scale || scale,
          extra_props: own && extra_props ? extra_props.merge(own) : own || extra_props,
        )
      end

      private def write_extra(json : JSON::Builder) : Nil
        if ep = @extra_props
          ep.each do |k, v|
            json.field k do
              v.to_json(json)
            end
          end
        end
      end

      # Returns `true` if `other` is structurally equal to this schema.
      def ==(other : Schema) : Bool
        same_as?(other, Set({UInt64, UInt64}).new)
      end

      # `compared` holds the pairs of records being compared, as records may
      # contain themselves.
      protected def same_as?(other : Schema, compared : Set({UInt64, UInt64})) : Bool
        return true if same?(other)
        return false unless @kind == other.kind && @logical_type == other.logical_type &&
                            @precision == other.precision && @scale == other.scale &&
                            fullname == other.fullname
        case @kind
        when .fixed?
          @fixed_size == other.fixed_size
        when .enum?
          @symbols == other.symbols
        when .array?
          @items.not_nil!.same_as?(other.items.not_nil!, compared)
        when .map?
          @values.not_nil!.same_as?(other.values.not_nil!, compared)
        when .union?
          @branches.size == other.branches.size &&
            @branches.zip(other.branches).all? { |a, b| a.same_as?(b, compared) }
        when .record?
          return true unless compared.add?({object_id, other.object_id})
          @fields.size == other.fields.size &&
            @fields.zip(other.fields).all? { |a, b| a.same_as?(b, compared) }
        else
          true
        end
      end

      # Writes the JSON schema representation of this schema to `io`.
      def to_s(io : IO) : Nil
        write_json(io)
      end
    end
  end
end
