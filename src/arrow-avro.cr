require "arrow-array"
require "object-store"

require "./arrow/avro/schema"
require "./arrow/avro/snappy"
require "./arrow/avro/codec"
require "./arrow/avro/ocf"
require "./arrow/avro/schema_registry"
require "./arrow/avro/arrow"
require "./arrow/avro/iceberg_manifest"

module Arrow
  module Avro
    VERSION = "0.1.0"
  end
end
