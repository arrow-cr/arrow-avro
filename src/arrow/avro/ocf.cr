require "random/secure"
require "./codec"
require "./codecs/block_codec"
require "./legacy_file"

module Arrow
  module Avro
    # Compression codecs supported for Apache Avro Object Container File (OCF) blocks.
    #
    # - `Null`: uncompressed blocks
    # - `Deflate`: raw RFC 1951 deflate via zlib
    # - `Snappy`: Snappy block framing via `compress-cr/snappy` plus trailing 4-byte IEEE CRC32
    # - `Zstandard`: Zstandard frames via `compress-cr/zstd`
    # - `Bzip2`, `Xz`: pure-Crystal bzip2 and xz (LZMA2) streams
    #
    # ```
    # codec = Arrow::Avro::OcfCodec.from_avro_name("snappy")
    # compressed = codec.compress("hello world".to_slice)
    # codec.decompress(compressed) # => "hello world".to_slice
    # ```
    enum OcfCodec : UInt8
      # No compression (`"null"`).
      Null
      # RFC 1951 raw DEFLATE compression (`"deflate"`).
      Deflate
      # Snappy compression with trailing 4-byte IEEE CRC32 checksum (`"snappy"`).
      Snappy
      # Zstandard compression (`"zstandard"`).
      Zstandard
      # Bzip2 compression (`"bzip2"`).
      Bzip2
      # XZ (LZMA2) compression (`"xz"`).
      Xz

      # Returns the canonical Avro OCF `avro.codec` metadata name for this codec.
      def avro_name : ::String
        case self
        in .null?      then "null"
        in .deflate?   then "deflate"
        in .snappy?    then "snappy"
        in .zstandard? then "zstandard"
        in .bzip2?     then "bzip2"
        in .xz?        then "xz"
        end
      end

      # Parses an Avro OCF `avro.codec` metadata name (for example `"deflate"`; `""`
      # is `"null"`) into an `OcfCodec`.
      #
      # Raises `CodecError` for unsupported codec names.
      def self.from_avro_name(name : ::String) : OcfCodec
        case name
        when "null", ""  then Null
        when "deflate"   then Deflate
        when "snappy"    then Snappy
        when "zstandard" then Zstandard
        when "bzip2"     then Bzip2
        when "xz"        then Xz
        else                  raise CodecError.new("Unsupported Avro OCF codec: #{name.inspect}")
        end
      end

      # Returns the compression levels to choose from, or `nil` if there is no choice.
      def levels : Range(Int32, Int32)?
        case self
        when .deflate?   then 0..9
        when .zstandard? then 1..22
        end
      end

      # Compresses an `uncompressed` OCF block payload according to this codec.
      #
      # Raises `CodecError` if compression fails.
      def compress(uncompressed : Bytes) : Bytes
        BlockCodec.new(self).compress(uncompressed).dup
      end

      # Decompresses a `compressed` OCF block payload of up to `max_size` bytes.
      #
      # Raises `CodecError` if the block is corrupt or larger.
      def decompress(compressed : Bytes, max_size : Int32 = OcfReader::DEFAULT_MAX_BLOCK_SIZE) : Bytes
        BlockCodec.new(self, max_size).decompress(compressed).dup
      end
    end

    # Apache Avro 1.11 Object Container File (OCF) magic bytes: `Obj\x01`.
    OCF_MAGIC = Bytes['O'.ord.to_u8, 'b'.ord.to_u8, 'j'.ord.to_u8, 1_u8]
    # Byte length (`16`) of the random OCF synchronization marker written after the header and each block.
    SYNC_SIZE = 16

    # Raw decompressed OCF data block.
    #
    # ```
    # reader = Arrow::Avro::OcfReader.new(io)
    # while block = reader.next_block
    #   block.object_count # => number of records in this block
    #   block.payload.size # => uncompressed Avro binary payload size
    # end
    # ```
    struct OcfBlock
      # Number of Avro objects encoded inside `#payload`.
      getter object_count : Int64
      # Decompressed Avro binary payload containing `#object_count` concatenated records.
      getter payload : Bytes

      # Creates an `OcfBlock` holding `object_count` records in `payload`.
      def initialize(@object_count : Int64, @payload : Bytes)
      end
    end

    # Streaming writer for Apache Avro Object Container Files (`.avro`).
    #
    # ```
    # schema = Arrow::Avro::Schema.record("Metric", [
    #   Arrow::Avro::Field.new("host", Arrow::Avro::Schema.string),
    #   Arrow::Avro::Field.new("val", Arrow::Avro::Schema.double),
    # ])
    # io = IO::Memory.new
    # written = Arrow::Avro::OcfWriter.open(io, schema, codec: Arrow::Avro::OcfCodec::Snappy) do |w|
    #   w.append(Hash(String, Arrow::Avro::Value){"host" => "node-1", "val" => 42.5})
    # end
    # written # => 1_i64
    # ```
    class OcfWriter
      # Default uncompressed byte threshold (`65_536`) before flushing an OCF data block.
      DEFAULT_SYNC_INTERVAL = 64 * 1024

      # Avro writer schema embedded in the OCF `avro.schema` header entry.
      getter schema : Schema
      # Compression codec applied to each OCF data block.
      getter codec : OcfCodec
      # 16-byte synchronization marker written after the header and each block.
      getter sync_marker : Bytes
      # OCF header metadata entries (`key => raw bytes`).
      getter metadata : Hash(::String, Bytes)
      # Uncompressed byte threshold that triggers automatic `#flush_block`.
      getter sync_interval : Int32
      # Total number of records written so far.
      getter records_written : Int64 = 0_i64
      # Returns `true` after `#close` has been called.
      getter? closed : Bool = false

      @io : IO
      @block_buf : IO::Memory
      @block_count : Int64 = 0_i64
      @block_codec : BlockCodec

      # Creates an `OcfWriter` targeting `io` and immediately writes the OCF file header.
      #
      # Custom `metadata` entries may be passed alongside the automatically populated
      # `avro.schema` and `avro.codec` entries. Raises `CodecError` if an explicit
      # `sync_marker` is not `SYNC_SIZE` bytes, and `ArgumentError` if `compression_level`
      # is not among the `OcfCodec#levels`. Without one, deflate uses 1 and zstandard 3.
      def initialize(
        @io : IO,
        @schema : Schema,
        @codec : OcfCodec = OcfCodec::Null,
        metadata : Hash(::String, ::String | Bytes)? = nil,
        sync_marker : Bytes? = nil,
        @sync_interval : Int32 = DEFAULT_SYNC_INTERVAL,
        compression_level : Int32? = nil,
      )
        @block_codec = BlockCodec.new(@codec, level: compression_level)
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
        compression_level : Int32? = nil,
        &
      ) : Int64
        writer = new(io, schema, codec, metadata, sync_marker, sync_interval, compression_level)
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
        start = @block_buf.size
        begin
          BinaryEncoder.write(@block_buf, @schema, value, include_block_size)
        rescue ex
          # Drop the partially encoded record so the block stays valid.
          intact = @block_buf.to_slice[0, start]
          @block_buf = IO::Memory.new
          @block_buf.write(intact)
          raise ex
        end
        @block_count += 1_i64
        @records_written += 1_i64
        flush_block if @block_buf.size >= @sync_interval
      end

      # Writes a pre-encoded Avro binary block of `object_count` records directly. If `io`
      # fails, now or in `#flush_block`, nothing more can be written, as parts of the block
      # may be in the file.
      def write_raw_block(object_count : Int64, uncompressed_payload : Bytes) : Nil
        raise CodecError.new("OcfWriter is already closed") if @closed
        return if object_count == 0_i64
        flush_block if @block_count > 0_i64
        write_block(object_count, @block_codec.compress(uncompressed_payload))
        @records_written += object_count
      end

      private def write_block(object_count : Int64, compressed : Bytes) : Nil
        BinaryEncoder.write_zigzag_long(@io, object_count)
        BinaryEncoder.write_zigzag_long(@io, compressed.size.to_i64)
        @io.write(compressed) unless compressed.empty?
        @io.write(@sync_marker)
      rescue ex
        @closed = true
        raise ex
      end

      # Flushes any buffered records as a single compressed OCF data block.
      def flush_block : Nil
        return if @block_count == 0_i64
        write_block(@block_count, @block_codec.compress(@block_buf.to_slice))
        @block_buf.clear
        @block_count = 0_i64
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
    #
    # ```
    # reader = Arrow::Avro::OcfReader.new(IO::Memory.new(bytes, writable: false))
    # reader.codec # => Arrow::Avro::OcfCodec::Snappy
    # rows = reader.read_all
    # ```
    class OcfReader
      # Default limit of the size of a decompressed block: 1 GiB.
      DEFAULT_MAX_BLOCK_SIZE = 1 << 30

      # Writer schema parsed from the OCF `avro.schema` header entry.
      getter schema : Schema
      # Optional reader schema for Avro schema evolution during `#each` and `#read_all`.
      getter reader_schema : Schema?
      # Block compression codec parsed from the OCF `avro.codec` header entry.
      getter codec : OcfCodec
      # Raw OCF header metadata entries (`key => value bytes`).
      getter metadata : Hash(::String, Bytes)
      # 16-byte synchronization marker verified after each data block.
      getter sync_marker : Bytes

      @io : IO
      @comp_scratch : Bytes = Bytes.empty
      @legacy : LegacyFile? = nil
      @block_codec : BlockCodec

      # Opens an `OcfReader` on `io` and parses the OCF header, schema, codec,
      # and sync marker.
      #
      # If `reader_schema` is provided, `#each` and `#read_all` resolve records
      # from `#schema` into `reader_schema`. Raises `CodecError` on invalid or
      # truncated headers.
      #
      # A block that is larger than `max_block_size` bytes when decompressed raises
      # `CodecError` when it is read.
      def initialize(@io : IO, @reader_schema : Schema? = nil, *, max_block_size : Int32 = DEFAULT_MAX_BLOCK_SIZE)
        magic = Bytes.new(4)
        begin
          @io.read_fully(magic)
        rescue IO::EOFError
          raise CodecError.new("Truncated Avro OCF header (missing magic)")
        end
        if magic == LegacyFile::MAGIC
          legacy = LegacyFile.new(@io)
          @legacy = legacy
          @metadata = legacy.metadata
          @sync_marker = legacy.sync_marker
          @schema = legacy.schema
          @codec = OcfCodec::Null
          @block_codec = BlockCodec.new(@codec, max_block_size)
          return
        end
        unless magic == OCF_MAGIC
          raise CodecError.new("Invalid Avro OCF magic: expected Obj\\x01, got #{magic.inspect}")
        end

        @metadata = Hash(::String, Bytes).new
        loop do
          count = BinaryDecoder.read_zigzag_long(@io)
          break if count == 0_i64
          if count < 0_i64
            raise CodecError.new("Invalid Avro OCF metadata block count: #{count}") if count == Int64::MIN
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
        @block_codec = BlockCodec.new(@codec, max_block_size)
      end

      # Returns the UTF-8 string value of OCF header metadata entry `key`, or `nil` if absent.
      def metadata_string(key : ::String) : ::String?
        @metadata[key]?.try { |b| ::String.new(b) }
      end

      # Reads the next data block, decompresses it, and verifies the trailing sync marker.
      # Returns `nil` at EOF.
      def next_block : OcfBlock?
        res = read_raw_block_header_and_compressed(reuse_comp_buf: !@codec.null?)
        return nil unless res
        object_count, compressed = res
        payload = @block_codec.decompress(compressed)
        payload = payload.dup unless @codec.null?
        OcfBlock.new(object_count, payload)
      ensure
        Arrow.keep_alive(self)
      end

      # Streams blocks yielding `{object_count, decompressed_payload}` where `payload`
      # may reference an internal reusable scratch buffer (valid only during the block yield).
      def each_block_scratch(& : Int64, Bytes ->) : Nil
        while res = next_block_scratch
          yield res[0], res[1]
        end
      end

      # :nodoc:
      def next_block_scratch : {Int64, Bytes}?
        res = read_raw_block_header_and_compressed(reuse_comp_buf: true)
        return nil unless res
        object_count, compressed = res
        {object_count, @block_codec.decompress(compressed)}
      end

      # Scans all remaining OCF block headers without decompressing payloads,
      # verifying sync markers and returning `{block_count, total_row_count}`.
      def count_blocks_and_rows : {Int32, Int64}
        blocks = 0
        rows = 0_i64
        while object_count = skip_raw_block
          raise CodecError.new("Avro OCF row count overflow") if rows > Int64::MAX - object_count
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
        BinaryDecoder.check_zero_width_count(object_count, @schema)
        object_count
      end

      private def skip_raw_block : Int64?
        if legacy = @legacy
          return legacy.next_block.try(&.[0])
        end
        object_count = read_block_object_count
        return nil unless object_count

        byte_count = BinaryDecoder.read_zigzag_long(@io)
        raise CodecError.new("Invalid negative OCF block byte_count: #{byte_count}") if byte_count < 0

        if (mem = @io).is_a?(IO::Memory)
          pos = mem.pos
          if byte_count > mem.bytesize - pos
            raise CodecError.new("Unexpected EOF reading OCF block payload (#{byte_count} bytes)")
          end
          pos += byte_count.to_i32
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

      private def read_raw_block_header_and_compressed(reuse_comp_buf : Bool) : {Int64, Bytes}?
        if legacy = @legacy
          return legacy.next_block
        end
        object_count = read_block_object_count
        return nil unless object_count

        byte_count = BinaryDecoder.read_zigzag_long(@io)
        raise CodecError.new("Invalid negative OCF block byte_count: #{byte_count}") if byte_count < 0
        raise CodecError.new("Avro OCF block of #{byte_count} bytes exceeds #{Int32::MAX}") if byte_count > Int32::MAX
        bc = byte_count.to_i32

        if (mem = @io).is_a?(IO::Memory)
          pos = mem.pos
          if bc > mem.bytesize - pos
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
                     elsif reuse_comp_buf && bc <= Math.max(@comp_scratch.size, 1_048_576)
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
                       buf = BinaryDecoder.read_exact(@io, byte_count, "OCF block payload")
                       @comp_scratch = buf if reuse_comp_buf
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

      # Iterates over every remaining decompressed `OcfBlock` in the container.
      def each_block(& : OcfBlock ->) : Nil
        while block = next_block
          yield block
        end
      end

      # Decodes and yields each Avro `Value` in the container, applying
      # `#reader_schema` resolution when configured.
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
          if bio.pos != block.payload.size
            raise CodecError.new("Avro OCF block has #{block.payload.size - bio.pos} bytes left after its last record")
          end
        end
      end

      # Decodes and returns all remaining Avro `Value`s in the container as an array.
      def read_all : ::Array(Value)
        out = ::Array(Value).new
        each { |v| out << v }
        out
      end
    end
  end
end
