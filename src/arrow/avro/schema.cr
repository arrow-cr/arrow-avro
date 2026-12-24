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
    enum TypeKind : UInt8
      Null
      Boolean
      Int
      Long
      Float
      Double
      Bytes
      String
      Fixed
      Enum
      Array
      Map
      Union
      Record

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

      def primitive? : Bool
        null? || boolean? || int? || long? || float? || double? || bytes? || string?
      end
    end

    # A single field inside an Avro `record` schema.
    class Field
      getter name : ::String
      getter schema : Schema
      getter doc : ::String?
      getter default : JSON::Any?
      getter? has_default : Bool
      getter aliases : ::Array(::String)
      getter order : ::String?
      getter extra_props : Hash(::String, JSON::Any)?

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

      def matches_name?(writer_name : ::String) : Bool
        @name == writer_name || @aliases.includes?(writer_name)
      end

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

      def ==(other : Field) : Bool
        @name == other.name &&
          @schema == other.schema &&
          @has_default == other.has_default? &&
          @default == other.default &&
          @aliases == other.aliases
      end
    end

    # Apache Avro 1.11 Schema representation supporting all primitive, complex,
    # named, and logical types (`date`, `timestamp-millis`, `timestamp-micros`,
    # `uuid`, `decimal`).
    class Schema
      getter kind : TypeKind
      getter name : ::String?
      getter namespace : ::String?
      getter doc : ::String?
      getter aliases : ::Array(::String)
      getter fields : ::Array(Field)
      getter symbols : ::Array(::String)
      getter default_symbol : ::String?
      getter fixed_size : Int32
      getter items : Schema?
      getter values : Schema?
      getter branches : ::Array(Schema)
      getter logical_type : ::String?
      getter precision : Int32?
      getter scale : Int32?
      getter extra_props : Hash(::String, JSON::Any)?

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

      def self.null : Schema
        new(TypeKind::Null)
      end

      def self.boolean : Schema
        new(TypeKind::Boolean)
      end

      def self.int(logical_type : ::String? = nil) : Schema
        new(TypeKind::Int, logical_type: logical_type)
      end

      def self.long(logical_type : ::String? = nil) : Schema
        new(TypeKind::Long, logical_type: logical_type)
      end

      def self.float : Schema
        new(TypeKind::Float)
      end

      def self.double : Schema
        new(TypeKind::Double)
      end

      def self.bytes(logical_type : ::String? = nil, precision : Int32? = nil, scale : Int32? = nil) : Schema
        new(TypeKind::Bytes, logical_type: logical_type, precision: precision, scale: scale)
      end

      def self.string(logical_type : ::String? = nil) : Schema
        new(TypeKind::String, logical_type: logical_type)
      end

      def self.date : Schema
        new(TypeKind::Int, logical_type: "date")
      end

      def self.timestamp_millis : Schema
        new(TypeKind::Long, logical_type: "timestamp-millis")
      end

      def self.timestamp_micros : Schema
        new(TypeKind::Long, logical_type: "timestamp-micros")
      end

      def self.uuid : Schema
        new(TypeKind::String, logical_type: "uuid")
      end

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

      def self.fixed(
        name : ::String,
        size : Int32,
        namespace : ::String? = nil,
        aliases : ::Array(::String) = [] of ::String,
        logical_type : ::String? = nil,
        precision : Int32? = nil,
        scale : Int32? = nil,
      ) : Schema
        raise SchemaError.new("Fixed size must be > 0, got #{size}") if size <= 0
        short, ns = split_name(name, namespace)
        new(TypeKind::Fixed, name: short, namespace: ns, aliases: aliases, fixed_size: size,
          logical_type: logical_type, precision: precision, scale: scale)
      end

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

      def self.array(items : Schema, logical_type : ::String? = nil, extra_props : Hash(::String, JSON::Any)? = nil) : Schema
        new(TypeKind::Array, items: items, logical_type: logical_type, extra_props: extra_props)
      end

      def self.map(values : Schema, extra_props : Hash(::String, JSON::Any)? = nil) : Schema
        new(TypeKind::Map, values: values, extra_props: extra_props)
      end

      def self.union(branches : ::Array(Schema)) : Schema
        raise SchemaError.new("Union must have at least one branch") if branches.empty?
        new(TypeKind::Union, branches: branches)
      end

      def self.nullable(inner : Schema) : Schema
        return inner if inner.kind.union? && inner.branches.any?(&.kind.null?)
        new(TypeKind::Union, branches: [Schema.null, inner])
      end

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

      def fullname_aliases : ::Array(::String)
        @aliases.map do |a|
          if a.includes?('.') || @namespace.nil? || @namespace.not_nil!.empty?
            a
          else
            "#{@namespace}.#{a}"
          end
        end
      end

      def matches_named?(writer : Schema) : Bool
        wf = writer.fullname
        rf = self.fullname
        return false unless wf && rf
        return true if wf == rf
        fullname_aliases.includes?(wf)
      end

      def nullable_union? : Bool
        @kind.union? && @branches.size == 2 &&
          ((@branches[0].kind.null? && !@branches[1].kind.null?) ||
            (@branches[1].kind.null? && !@branches[0].kind.null?))
      end

      def non_null_branch : Schema?
        return nil unless nullable_union?
        @branches[0].kind.null? ? @branches[1] : @branches[0]
      end

      def null_branch_index : Int32?
        return nil unless @kind.union?
        @branches.index(&.kind.null?)
      end

      def field(name : ::String) : Field?
        @fields.find { |f| f.name == name }
      end

      # --- Parsing (Avro 1.11 JSON Schema) ---

      def self.parse(json_str : ::String) : Schema
        any = JSON.parse(json_str)
        named = {} of ::String => Schema
        from_json_any(any, nil, named)
      rescue ex : JSON::ParseException
        raise SchemaError.new("Invalid Avro schema JSON: #{ex.message}")
      end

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
          raise SchemaError.new("Union schema cannot be empty") if branches.empty?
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
        unless type_str
          # Nested schema object inside `"type"`
          return from_json_any(type_any, enclosing_ns, named)
        end

        logical_type = obj["logicalType"]?.try(&.as_s?)
        precision = obj["precision"]?.try(&.as_i?)
        scale = obj["scale"]?.try(&.as_i?)
        extra = extract_extra(obj, RESERVED_OBJ_KEYS)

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
          raise SchemaError.new("Fixed schema #{raw_name} size must be > 0") if size <= 0
          aliases = parse_aliases(obj["aliases"]?)
          if logical_type == "decimal"
            scale ||= 0
          end
          s = Schema.new(
            TypeKind::Fixed,
            name: short,
            namespace: ns,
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

      def to_json : ::String
        JSON.build do |json|
          to_json(json)
        end
      end

      def to_json(json : JSON::Builder, enclosing_ns : ::String? = nil, seen : Set(::String) = Set(::String).new) : Nil
        case @kind
        when .null?, .boolean?, .int?, .long?, .float?, .double?, .bytes?, .string?
          if @logical_type.nil? && @extra_props.nil?
            json.string(@kind.avro_name)
          else
            json.object do
              json.field "type", @kind.avro_name
              if lt = @logical_type
                json.field "logicalType", lt
              end
              if p = @precision
                json.field "precision", p
              end
              if s = @scale
                json.field "scale", s
              end
              write_extra(json)
            end
          end
        when .union?
          json.array do
            @branches.each { |b| b.to_json(json, enclosing_ns, seen) }
          end
        when .array?
          json.object do
            json.field "type", "array"
            json.field "items" do
              @items.not_nil!.to_json(json, enclosing_ns, seen)
            end
            if lt = @logical_type
              json.field "logicalType", lt
            end
            write_extra(json)
          end
        when .map?
          json.object do
            json.field "type", "map"
            json.field "values" do
              @values.not_nil!.to_json(json, enclosing_ns, seen)
            end
            write_extra(json)
          end
        when .fixed?
          fn = fullname.not_nil!
          if seen.includes?(fn)
            json.string(fn)
            return
          end
          seen << fn
          json.object do
            json.field "type", "fixed"
            json.field "name", @name.not_nil!
            if ns = @namespace
              json.field "namespace", ns if ns != enclosing_ns
            end
            json.field "size", @fixed_size
            unless @aliases.empty?
              json.field "aliases", @aliases
            end
            if lt = @logical_type
              json.field "logicalType", lt
            end
            if p = @precision
              json.field "precision", p
            end
            if s = @scale
              json.field "scale", s
            end
            write_extra(json)
          end
        when .enum?
          fn = fullname.not_nil!
          if seen.includes?(fn)
            json.string(fn)
            return
          end
          seen << fn
          json.object do
            json.field "type", "enum"
            json.field "name", @name.not_nil!
            if ns = @namespace
              json.field "namespace", ns if ns != enclosing_ns
            end
            if d = @doc
              json.field "doc", d
            end
            json.field "symbols", @symbols
            if ds = @default_symbol
              json.field "default", ds
            end
            unless @aliases.empty?
              json.field "aliases", @aliases
            end
            write_extra(json)
          end
        when .record?
          fn = fullname.not_nil!
          if seen.includes?(fn)
            json.string(fn)
            return
          end
          seen << fn
          json.object do
            json.field "type", "record"
            json.field "name", @name.not_nil!
            if ns = @namespace
              json.field "namespace", ns if ns != enclosing_ns
            end
            if d = @doc
              json.field "doc", d
            end
            unless @aliases.empty?
              json.field "aliases", @aliases
            end
            json.field "fields" do
              json.array do
                @fields.each { |f| f.to_json(json, @namespace || enclosing_ns, seen) }
              end
            end
            write_extra(json)
          end
        end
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

      def ==(other : Schema) : Bool
        return true if same?(other)
        return false unless @kind == other.kind && @logical_type == other.logical_type &&
                            @precision == other.precision && @scale == other.scale
        case @kind
        when .null?, .boolean?, .int?, .long?, .float?, .double?, .bytes?, .string?
          true
        when .fixed?
          fullname == other.fullname && @fixed_size == other.fixed_size
        when .enum?
          fullname == other.fullname && @symbols == other.symbols
        when .array?
          @items == other.items
        when .map?
          @values == other.values
        when .union?
          @branches == other.branches
        when .record?
          fullname == other.fullname && @fields == other.fields
        else
          false
        end
      end

      def to_s(io : IO) : Nil
        io << to_json
      end
    end
  end
end
