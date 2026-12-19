require "compress/deflate"
require "random/secure"
require "./codec"
require "./snappy"

module Querious
  module Avro
    enum OcfCodec : UInt8
      Null
      Deflate
      Snappy

      def avro_name : ::String
        case self
        when .null?    then "null"
        when .deflate? then "deflate"
        when .snappy?  then "snappy"
        else                raise CodecError.new("Unknown OCF codec: #{self}")
        end
      end

      def self.from_avro_name(name : ::String) : OcfCodec
        case name
        when "null", "" then Null
        when "deflate"  then Deflate
        when "snappy"   then Snappy
        else                 raise CodecError.new("Unsupported Avro OCF codec: #{name.inspect}")
        end
      end

      def compress(uncompressed : Bytes) : Bytes
        case self
        when .null?
          uncompressed
        when .deflate?
          io = IO::Memory.new(Math.max(64, uncompressed.size // 2))
          Compress::Deflate::Writer.open(io) do |deflate|
            deflate.write(uncompressed) unless uncompressed.empty?
          end
          io.to_slice
        when .snappy?
          SnappyCodec.compress_avro_block(uncompressed)
        else
          raise CodecError.new("Unsupported OCF codec: #{self}")
        end
      end

      def decompress(compressed : Bytes) : Bytes
        case self
        when .null?
          compressed
        when .deflate?
          io = IO::Memory.new(Math.max(64, compressed.size * 2))
          Compress::Deflate::Reader.open(IO::Memory.new(compressed, writable: false)) do |inflate|
            IO.copy(inflate, io)
          end
          io.to_slice
        when .snappy?
          SnappyCodec.decompress_avro_block(compressed)
        else
          raise CodecError.new("Unsupported OCF codec: #{self}")
        end
      end
    end

    # Apache Avro 1.11 Object Container File (OCF) magic bytes: `Obj\x01`.
    OCF_MAGIC = Bytes['O'.ord.to_u8, 'b'.ord.to_u8, 'j'.ord.to_u8, 1_u8]
    SYNC_SIZE = 16

    # Raw decompressed OCF data block.
    struct OcfBlock
      getter object_count : Int64
      getter payload : Bytes

      def initialize(@object_count : Int64, @payload : Bytes)
      end
    end

    # Streaming writer for Apache Avro Object Container Files (`.avro`).
    class OcfWriter
      DEFAULT_SYNC_INTERVAL = 64 * 1024

      getter schema : Schema
      getter codec : OcfCodec
      getter sync_marker : Bytes
      getter metadata : Hash(::String, Bytes)
      getter sync_interval : Int32
      getter records_written : Int64 = 0_i64
      getter? closed : Bool = false

      @io : IO
      @block_buf : IO::Memory
      @block_count : Int64 = 0_i64

      def initialize(
        @io : IO,
        @schema : Schema,
        @codec : OcfCodec = OcfCodec::Null,
        metadata : Hash(::String, ::String | Bytes)? = nil,
        sync_marker : Bytes? = nil,
        @sync_interval : Int32 = DEFAULT_SYNC_INTERVAL,
      )
        @sync_marker = if sm = sync_marker
                         raise CodecError.new("OCF sync marker must be #{SYNC_SIZE} bytes, got #{sm.size}") unless sm.size == SYNC_SIZE
                         sm.dup
                       else
                         Random::Secure.random_bytes(SYNC_SIZE)
                       end
        @metadata = Hash(::String, Bytes).new
        if meta = metadata
          meta.each do |k, v|
            @metadata[k] = v.is_a?(Bytes) ? v.dup : v.to_slice.dup
          end
        end
        @metadata["avro.schema"] = @schema.to_json.to_slice.dup
        @metadata["avro.codec"] = @codec.avro_name.to_slice.dup

        @block_buf = IO::Memory.new(Math.min(@sync_interval, 65_536))
        write_header
      end

      def self.open(
        io : IO,
        schema : Schema,
        codec : OcfCodec = OcfCodec::Null,
        metadata : Hash(::String, ::String | Bytes)? = nil,
        sync_marker : Bytes? = nil,
        sync_interval : Int32 = DEFAULT_SYNC_INTERVAL,
        &
      ) : Int64
        writer = new(io, schema, codec, metadata, sync_marker, sync_interval)
        begin
          yield writer
        ensure
          writer.close
        end
        writer.records_written
      end

      def append(value : Value, include_block_size : Bool = false) : Nil
        raise CodecError.new("OcfWriter is already closed") if @closed
        BinaryEncoder.write(@block_buf, @schema, value, include_block_size)
        @block_count += 1_i64
        @records_written += 1_i64
        flush_block if @block_buf.size >= @sync_interval
      end

      # Writes a pre-encoded Avro binary block of `object_count` records directly.
      def write_raw_block(object_count : Int64, uncompressed_payload : Bytes) : Nil
        raise CodecError.new("OcfWriter is already closed") if @closed
        return if object_count == 0_i64
        flush_block if @block_count > 0_i64
        compressed = @codec.compress(uncompressed_payload)
        BinaryEncoder.write_zigzag_long(@io, object_count)
        BinaryEncoder.write_zigzag_long(@io, compressed.size.to_i64)
        @io.write(compressed) unless compressed.empty?
        @io.write(@sync_marker)
        @records_written += object_count
      end

      def flush_block : Nil
        return if @block_count == 0_i64
        uncompressed = @block_buf.to_slice
        compressed = @codec.compress(uncompressed)
        BinaryEncoder.write_zigzag_long(@io, @block_count)
        BinaryEncoder.write_zigzag_long(@io, compressed.size.to_i64)
        @io.write(compressed) unless compressed.empty?
        @io.write(@sync_marker)
        @block_buf.clear
        @block_count = 0_i64
      end

      def close : Nil
        return if @closed
        flush_block
        @closed = true
      end

      private def write_header : Nil
        @io.write(OCF_MAGIC)
        # Header metadata map: map<bytes>
        unless @metadata.empty?
          BinaryEncoder.write_zigzag_long(@io, @metadata.size.to_i64)
          @metadata.each do |k, v|
            BinaryEncoder.write_string(@io, k)
            BinaryEncoder.write_bytes(@io, v)
          end
        end
        BinaryEncoder.write_zigzag_long(@io, 0_i64)
        @io.write(@sync_marker)
      end
    end

    # Streaming reader for Apache Avro Object Container Files (`.avro`).
    class OcfReader
      getter schema : Schema
      getter reader_schema : Schema?
      getter codec : OcfCodec
      getter metadata : Hash(::String, Bytes)
      getter sync_marker : Bytes

      @io : IO

      def initialize(@io : IO, @reader_schema : Schema? = nil)
        magic = Bytes.new(4)
        begin
          @io.read_fully(magic)
        rescue IO::EOFError
          raise CodecError.new("Truncated Avro OCF header (missing magic)")
        end
        unless magic == OCF_MAGIC
          raise CodecError.new("Invalid Avro OCF magic: expected Obj\\x01, got #{magic.inspect}")
        end

        @metadata = Hash(::String, Bytes).new
        loop do
          count = BinaryDecoder.read_zigzag_long(@io)
          break if count == 0_i64
          if count < 0_i64
            count = -count
            _byte_size = BinaryDecoder.read_zigzag_long(@io)
          end
          count.times do
            key = BinaryDecoder.read_string(@io)
            val = BinaryDecoder.read_bytes(@io)
            @metadata[key] = val
          end
        end

        @sync_marker = Bytes.new(SYNC_SIZE)
        begin
          @io.read_fully(@sync_marker)
        rescue IO::EOFError
          raise CodecError.new("Truncated Avro OCF header (missing 16-byte sync marker)")
        end

        schema_bytes = @metadata["avro.schema"]? || raise CodecError.new("Avro OCF header missing required 'avro.schema' metadata")
        @schema = Schema.parse(::String.new(schema_bytes))

        codec_bytes = @metadata["avro.codec"]?
        @codec = codec_bytes ? OcfCodec.from_avro_name(::String.new(codec_bytes)) : OcfCodec::Null
      end

      def metadata_string(key : ::String) : ::String?
        @metadata[key]?.try { |b| ::String.new(b) }
      end

      # Reads the next data block, decompresses it, and verifies the trailing sync marker.
      # Returns `nil` at EOF.
      def next_block : OcfBlock?
        first_byte = @io.read_byte
        return nil unless first_byte

        # Decode zigzag long starting from first_byte
        u = (first_byte & 0x7F_u8).to_u64
        if (first_byte & 0x80_u8) != 0_u8
          shift = 7
          loop do
            b = @io.read_byte || raise CodecError.new("Unexpected EOF reading OCF block count")
            u |= ((b & 0x7F_u8).to_u64 << shift)
            break if (b & 0x80_u8) == 0_u8
            shift += 7
            raise CodecError.new("OCF block count varint overflow") if shift >= 64
          end
        end
        object_count = ((u >> 1).to_i64!) ^ -((u & 1_u64).to_i64!)
        raise CodecError.new("Invalid negative OCF block object_count: #{object_count}") if object_count < 0

        byte_count = BinaryDecoder.read_zigzag_long(@io)
        raise CodecError.new("Invalid negative OCF block byte_count: #{byte_count}") if byte_count < 0

        compressed = Bytes.new(byte_count.to_i32)
        begin
          @io.read_fully(compressed) if byte_count > 0
        rescue IO::EOFError
          raise CodecError.new("Unexpected EOF reading OCF block payload (#{byte_count} bytes)")
        end

        sync = Bytes.new(SYNC_SIZE)
        begin
          @io.read_fully(sync)
        rescue IO::EOFError
          raise CodecError.new("Unexpected EOF reading OCF block sync marker")
        end
        unless sync == @sync_marker
          raise CodecError.new("Avro OCF sync marker mismatch")
        end

        payload = @codec.decompress(compressed)
        OcfBlock.new(object_count, payload)
      end

      def each_block(& : OcfBlock ->) : Nil
        while block = next_block
          yield block
        end
      end

      def each(& : Value ->) : Nil
        rs = @reader_schema
        each_block do |block|
          bio = IO::Memory.new(block.payload, writable: false)
          if rs
            block.object_count.times do
              yield BinaryDecoder.read_resolved(bio, @schema, rs)
            end
          else
            block.object_count.times do
              yield BinaryDecoder.read(bio, @schema)
            end
          end
        end
      end

      def read_all : ::Array(Value)
        out = ::Array(Value).new
        each { |v| out << v }
        out
      end
    end
  end
end
