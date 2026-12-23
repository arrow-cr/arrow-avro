require "arrow-array"
require "arrow-file"
require "deflate"
require "object-store"
require "snappy"

require "./arrow/avro/schema"
require "./arrow/avro/snappy"
require "./arrow/avro/codec"
require "./arrow/avro/ocf"
require "./arrow/avro/schema_registry"
require "./arrow/avro/arrow"
require "./arrow/avro/format"
require "./arrow/avro/iceberg_manifest"

module Arrow
  module Avro
    VERSION = "0.1.0"
  end
end
