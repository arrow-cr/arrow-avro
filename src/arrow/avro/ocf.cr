require "compress/deflate"
require "digest/crc32"
require "random/secure"
require "snappy"
require "./codec"
require "./snappy"

module Arrow
  module Avro
    # Compression codecs supported for Apache Avro Object Container File (OCF) blocks.
    #
    # - `Null`: uncompressed blocks
    # - `Deflate`: raw RFC 1951 deflate via Crystal stdlib `Compress::Deflate`
    # - `Snappy`: Snappy block framing via `compress-cr/snappy` plus trailing 4-byte IEEE CRC32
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
          begin
            io = IO::Memory.new
            Compress::Deflate::Writer.open(io, level: 1) { |w| w.write(uncompressed) }
            io.to_slice
          rescue ex : Compress::Deflate::Error
            raise CodecError.new(ex.message)
          end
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
          begin
            Compress::Deflate::Reader.open(IO::Memory.new(compressed, writable: false), &.getb_to_end)
          rescue ex : Compress::Deflate::Error
            raise CodecError.new(ex.message)
          end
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
      @snappy_ht : Slice(UInt16)? = nil
      @snappy_buf : Bytes = Bytes.empty
      @deflate_io : IO::Memory? = nil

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

      # Opens an `OcfWriter`, yields it to the block, guarantees `#close`, and
      # returns the total number of records written.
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

      # Encodes and buffers a single Avro `value`, flushing a compressed OCF
      # data block whenever the buffer reaches `#sync_interval`.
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
        compressed = compress_block(uncompressed_payload)
        BinaryEncoder.write_zigzag_long(@io, object_count)
        BinaryEncoder.write_zigzag_long(@io, compressed.size.to_i64)
        @io.write(compressed) unless compressed.empty?
        @io.write(@sync_marker)
        @records_written += object_count
      end

      # Flushes any buffered records as a single compressed OCF data block.
      def flush_block : Nil
        return if @block_count == 0_i64
        uncompressed = @block_buf.to_slice
        compressed = compress_block(uncompressed)
        BinaryEncoder.write_zigzag_long(@io, @block_count)
        BinaryEncoder.write_zigzag_long(@io, compressed.size.to_i64)
        @io.write(compressed) unless compressed.empty?
        @io.write(@sync_marker)
        @block_buf.clear
        @block_count = 0_i64
      end

      private def compress_block(uncompressed : Bytes) : Bytes
        if @codec.snappy?
          needed = ::Snappy.max_compressed_length(uncompressed.size) + 4
          if @snappy_buf.size < needed
            @snappy_buf = Bytes.new(Math.max(needed, @snappy_buf.size * 2))
          end
          ht = @snappy_ht ||= Slice(UInt16).new(::Snappy::HASH_SIZE, 0_u16)
          written = begin
            ::Snappy.compress_into(uncompressed, @snappy_buf.to_unsafe, ht)
          rescue ex : ::Snappy::Error
            raise CodecError.new(ex.message)
          end
          crc = Digest::CRC32.checksum(uncompressed)
          IO::ByteFormat::BigEndian.encode(crc, @snappy_buf[written, 4])
          @snappy_buf[0, written + 4]
        elsif @codec.deflate?
          io = @deflate_io ||= IO::Memory.new
          io.clear
          begin
            Compress::Deflate::Writer.open(io, level: 1) { |w| w.write(uncompressed) }
          rescue ex : Compress::Deflate::Error
            raise CodecError.new(ex.message)
          end
          io.to_slice
        else
          @codec.compress(uncompressed)
        end
      end

      # Flushes any remaining buffered records and marks the writer closed.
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
      @comp_scratch : Bytes = Bytes.empty
      @decomp_scratch : Bytes = Bytes.empty
      @deflate_io : IO::Memory? = nil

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
        res = read_raw_block_header_and_compressed(reuse_comp_buf: !@codec.null?)
        return nil unless res
        object_count, compressed = res
        payload = @codec.decompress(compressed)
        OcfBlock.new(object_count, payload)
      end

      # Streams blocks yielding `{object_count, decompressed_payload}` where `payload`
      # may reference an internal reusable scratch buffer (valid only during the block yield).
      def each_block_scratch(& : Int64, Bytes ->) : Nil
        while res = next_block_scratch
          yield res[0], res[1]
        end
      end

      # Reads and decompresses the next OCF block using reusable internal scratch
      # buffers (valid until the next call). Returns `nil` at EOF.
      protected def next_block_scratch : {Int64, Bytes}?
        res = read_raw_block_header_and_compressed(reuse_comp_buf: true)
        return nil unless res
        object_count, compressed = res
        payload = if @codec.snappy?
                    decompress_snappy_scratch(compressed)
                  elsif @codec.deflate?
                    decompress_deflate_scratch(compressed)
                  else
                    @codec.decompress(compressed)
                  end
        {object_count, payload}
      end

      # Scans all remaining OCF block headers without decompressing payloads,
      # verifying sync markers and returning `{block_count, total_row_count}`.
      def count_blocks_and_rows : {Int32, Int64}
        blocks = 0
        rows = 0_i64
        while object_count = skip_raw_block
          blocks += 1
          rows += object_count
        end
        {blocks, rows}
      end

      private def read_block_object_count : Int64?
        first_byte = @io.read_byte
        return nil unless first_byte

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
        object_count
      end

      private def skip_raw_block : Int64?
        object_count = read_block_object_count
        return nil unless object_count

        byte_count = BinaryDecoder.read_zigzag_long(@io)
        raise CodecError.new("Invalid negative OCF block byte_count: #{byte_count}") if byte_count < 0

        if (mem = @io).is_a?(IO::Memory)
          bc = byte_count.to_i32
          pos = mem.pos
          if pos + bc > mem.bytesize
            raise CodecError.new("Unexpected EOF reading OCF block payload (#{byte_count} bytes)")
          end
          pos += bc
          if pos + SYNC_SIZE > mem.bytesize
            raise CodecError.new("Unexpected EOF reading OCF block sync marker")
          end
          if LibC.memcmp((mem.buffer + pos).as(Void*), @sync_marker.to_unsafe.as(Void*), SYNC_SIZE.to_u64) != 0
            raise CodecError.new("Avro OCF sync marker mismatch")
          end
          mem.pos = pos + SYNC_SIZE
          return object_count
        end

        if byte_count > 0_i64
          begin
            @io.skip(byte_count)
          rescue IO::EOFError
            raise CodecError.new("Unexpected EOF reading OCF block payload (#{byte_count} bytes)")
          end
        end

        sync = uninitialized StaticArray(UInt8, 16)
        begin
          @io.read_fully(sync.to_slice)
        rescue IO::EOFError
          raise CodecError.new("Unexpected EOF reading OCF block sync marker")
        end
        if LibC.memcmp(sync.to_unsafe.as(Void*), @sync_marker.to_unsafe.as(Void*), SYNC_SIZE.to_u64) != 0
          raise CodecError.new("Avro OCF sync marker mismatch")
        end

        object_count
      end

      private def decompress_deflate_scratch(compressed : Bytes) : Bytes
        io = @deflate_io ||= IO::Memory.new
        io.clear
        begin
          Compress::Deflate::Reader.open(IO::Memory.new(compressed, writable: false)) { |r| IO.copy(r, io) }
        rescue ex : Compress::Deflate::Error
          raise CodecError.new(ex.message)
        end
        io.to_slice
      end

      private def decompress_snappy_scratch(block : Bytes) : Bytes
        raise CodecError.new("Truncated Avro Snappy block (missing 4-byte CRC32)") if block.size < 4
        payload = block[0, block.size - 4]
        expected_crc = IO::ByteFormat::BigEndian.decode(UInt32, block[block.size - 4, 4])
        ulen = begin
          ::Snappy.uncompressed_length(payload)
        rescue ex : ::Snappy::Error
          raise CodecError.new(ex.message)
        end
        uncompressed = if ulen == 0
                         Bytes.empty
                       else
                         if @decomp_scratch.size < ulen
                           @decomp_scratch = Bytes.new(Math.max(ulen, @decomp_scratch.size * 2))
                         end
                         written = begin
                           ::Snappy.decompress_into(payload, @decomp_scratch.to_unsafe, ulen)
                         rescue ex : ::Snappy::Error
                           raise CodecError.new(ex.message)
                         end
                         @decomp_scratch[0, written]
                       end
        actual_crc = Digest::CRC32.checksum(uncompressed)
        unless actual_crc == expected_crc
          raise CodecError.new(
            "Avro Snappy CRC32 mismatch: expected 0x#{expected_crc.to_s(16)}, got 0x#{actual_crc.to_s(16)}"
          )
        end
        uncompressed
      end

      private def read_raw_block_header_and_compressed(reuse_comp_buf : Bool) : {Int64, Bytes}?
        object_count = read_block_object_count
        return nil unless object_count

        byte_count = BinaryDecoder.read_zigzag_long(@io)
        raise CodecError.new("Invalid negative OCF block byte_count: #{byte_count}") if byte_count < 0
        bc = byte_count.to_i32

        if (mem = @io).is_a?(IO::Memory)
          pos = mem.pos
          if pos + bc > mem.bytesize
            raise CodecError.new("Unexpected EOF reading OCF block payload (#{byte_count} bytes)")
          end
          compressed = bc > 0 ? Bytes.new(mem.buffer + pos, bc) : Bytes.empty
          pos += bc
          if pos + SYNC_SIZE > mem.bytesize
            raise CodecError.new("Unexpected EOF reading OCF block sync marker")
          end
          if LibC.memcmp((mem.buffer + pos).as(Void*), @sync_marker.to_unsafe.as(Void*), SYNC_SIZE.to_u64) != 0
            raise CodecError.new("Avro OCF sync marker mismatch")
          end
          mem.pos = pos + SYNC_SIZE
          return {object_count, compressed}
        end

        compressed = if bc == 0
                       Bytes.empty
                     elsif reuse_comp_buf
                       if @comp_scratch.size < bc
                         @comp_scratch = Bytes.new(Math.max(bc, @comp_scratch.size * 2))
                       end
                       slice = @comp_scratch[0, bc]
                       begin
                         @io.read_fully(slice)
                       rescue IO::EOFError
                         raise CodecError.new("Unexpected EOF reading OCF block payload (#{byte_count} bytes)")
                       end
                       slice
                     else
                       buf = Bytes.new(bc)
                       begin
                         @io.read_fully(buf)
                       rescue IO::EOFError
                         raise CodecError.new("Unexpected EOF reading OCF block payload (#{byte_count} bytes)")
                       end
                       buf
                     end

        sync = uninitialized StaticArray(UInt8, 16)
        begin
          @io.read_fully(sync.to_slice)
        rescue IO::EOFError
          raise CodecError.new("Unexpected EOF reading OCF block sync marker")
        end
        if LibC.memcmp(sync.to_unsafe.as(Void*), @sync_marker.to_unsafe.as(Void*), SYNC_SIZE.to_u64) != 0
          raise CodecError.new("Avro OCF sync marker mismatch")
        end

        {object_count, compressed}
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
