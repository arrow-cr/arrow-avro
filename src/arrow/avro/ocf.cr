require "compress/deflate"
require "random/secure"
require "sync"
require "./codec"
require "./snappy"

module Arrow
  module Avro
    @[Link("z")]
    private lib LibAvroZ
      fun inflateReset(stream : LibZ::ZStream*) : LibZ::Error
    end

    # Thread-safe pooled LibZ deflate/inflate scratch eliminating per-block
    # `deflateInit2`/`deflateEnd` and `IO::Memory` allocations for Avro OCF Deflate blocks.
    class DeflateScratch
      MAX_POOLED = 16
      @@mutex = Sync::Mutex.new
      @@pool = [] of DeflateScratch

      property buf : Bytes = Bytes.empty
      @def_init : Bool = false
      @z_def : LibZ::ZStream = LibZ::ZStream.new
      @inf_init : Bool = false
      @z_inf : LibZ::ZStream = LibZ::ZStream.new

      def self.acquire : DeflateScratch
        @@mutex.synchronize { @@pool.pop? } || new
      end

      def release : Nil
        @buf = Bytes.empty if @buf.size > 4 * 1024 * 1024
        kept = @@mutex.synchronize do
          if @@pool.size < MAX_POOLED
            @@pool << self
            true
          else
            false
          end
        end
        finalize_streams unless kept
      end

      def finalize
        finalize_streams
      end

      private def finalize_streams : Nil
        if @def_init
          LibZ.deflateEnd(pointerof(@z_def))
          @def_init = false
        end
        if @inf_init
          LibZ.inflateEnd(pointerof(@z_inf))
          @inf_init = false
        end
      end

      def compress(uncompressed : Bytes) : Bytes
        unless @def_init
          @z_def = LibZ::ZStream.new
          err = LibZ.deflateInit2(
            pointerof(@z_def),
            1, # Z_BEST_SPEED: RFC-1951 compliant, avoids zlib lvl-6 pathological float64 hash chains
            LibZ::Z_DEFLATED,
            -LibZ::MAX_BITS,
            LibZ::DEF_MEM_LEVEL,
            0,
            LibZ.zlibVersion,
            sizeof(LibZ::ZStream),
          )
          raise CodecError.new("Avro deflateInit2 failed: #{err}") unless err.ok?
          @def_init = true
        else
          err = LibZ.deflateReset(pointerof(@z_def))
          raise CodecError.new("Avro deflateReset failed: #{err}") unless err.ok?
        end

        bound = uncompressed.size + (uncompressed.size >> 8) + 64
        if @buf.size < bound
          @buf = Bytes.new(Math.max(bound, @buf.size * 2))
        end

        @z_def.next_in = uncompressed.to_unsafe
        @z_def.avail_in = uncompressed.size.to_u32
        @z_def.next_out = @buf.to_unsafe
        @z_def.avail_out = @buf.size.to_u32

        res = LibZ.deflate(pointerof(@z_def), LibZ::Flush::FINISH)
        unless res.stream_end?
          raise CodecError.new("Avro deflate failed: #{res}")
        end
        @buf[0, @z_def.total_out.to_i32]
      end

      def decompress(compressed : Bytes) : Bytes
        return Bytes.empty if compressed.empty?
        unless @inf_init
          @z_inf = LibZ::ZStream.new
          err = LibZ.inflateInit2(
            pointerof(@z_inf),
            -LibZ::MAX_BITS,
            LibZ.zlibVersion,
            sizeof(LibZ::ZStream),
          )
          raise CodecError.new("Avro inflateInit2 failed: #{err}") unless err.ok?
          @inf_init = true
        else
          err = LibAvroZ.inflateReset(pointerof(@z_inf))
          raise CodecError.new("Avro inflateReset failed: #{err}") unless err.ok?
        end

        est = Math.max(65_536, compressed.size * 4)
        if @buf.size < est
          @buf = Bytes.new(est)
        end

        @z_inf.next_in = compressed.to_unsafe
        @z_inf.avail_in = compressed.size.to_u32
        out_pos = 0

        loop do
          if out_pos >= @buf.size
            nb = Bytes.new(@buf.size * 2)
            Intrinsics.memcpy(nb.to_unsafe.as(Void*), @buf.to_unsafe.as(Void*), out_pos.to_u64, false)
            @buf = nb
          end
          @z_inf.next_out = @buf.to_unsafe + out_pos
          @z_inf.avail_out = (@buf.size - out_pos).to_u32
          res = LibZ.inflate(pointerof(@z_inf), LibZ::Flush::NO_FLUSH)
          out_pos = @z_inf.total_out.to_i32
          break if res.stream_end?
          if res.ok? || res.buf_error?
            if @z_inf.avail_out == 0
              next
            end
            break if @z_inf.avail_in == 0
          else
            raise CodecError.new("Avro inflate failed: #{res}")
          end
        end

        @buf[0, out_pos]
      end
    end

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
          sc = DeflateScratch.acquire
          begin
            sc.compress(uncompressed).dup
          ensure
            sc.release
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
          sc = DeflateScratch.acquire
          begin
            sc.decompress(compressed).dup
          ensure
            sc.release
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
      @deflate_scratch : DeflateScratch? = nil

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
        compressed = compress_block(uncompressed_payload)
        BinaryEncoder.write_zigzag_long(@io, object_count)
        BinaryEncoder.write_zigzag_long(@io, compressed.size.to_i64)
        @io.write(compressed) unless compressed.empty?
        @io.write(@sync_marker)
        @records_written += object_count
      end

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
          needed = SnappyCodec.max_compressed_length(uncompressed.size) + 4
          if @snappy_buf.size < needed
            @snappy_buf = Bytes.new(Math.max(needed, @snappy_buf.size * 2))
          end
          ht = @snappy_ht ||= Slice(UInt16).new(SnappyCodec::HASH_SIZE, 0_u16)
          written = SnappyCodec.compress_into(uncompressed, @snappy_buf.to_unsafe, ht)
          crc = Digest::CRC32.checksum(uncompressed)
          IO::ByteFormat::BigEndian.encode(crc, @snappy_buf[written, 4])
          @snappy_buf[0, written + 4]
        elsif @codec.deflate?
          sc = @deflate_scratch ||= DeflateScratch.acquire
          sc.compress(uncompressed)
        else
          @codec.compress(uncompressed)
        end
      end

      def close : Nil
        return if @closed
        begin
          flush_block
          @closed = true
        ensure
          if sc = @deflate_scratch
            @deflate_scratch = nil
            sc.release
          end
        end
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
        def_sc : DeflateScratch? = @codec.deflate? ? DeflateScratch.acquire : nil
        begin
          while res = read_raw_block_header_and_compressed(reuse_comp_buf: true)
            object_count, compressed = res
            payload = if @codec.snappy?
                        decompress_snappy_scratch(compressed)
                      elsif sc = def_sc
                        sc.decompress(compressed)
                      else
                        @codec.decompress(compressed)
                      end
            yield object_count, payload
          end
        ensure
          def_sc.try(&.release)
        end
      end

      private def decompress_snappy_scratch(block : Bytes) : Bytes
        raise CodecError.new("Truncated Avro Snappy block (missing 4-byte CRC32)") if block.size < 4
        payload = block[0, block.size - 4]
        expected_crc = IO::ByteFormat::BigEndian.decode(UInt32, block[block.size - 4, 4])
        ulen = SnappyCodec.uncompressed_length(payload)
        uncompressed = if ulen == 0
                         Bytes.empty
                       else
                         if @decomp_scratch.size < ulen
                           @decomp_scratch = Bytes.new(Math.max(ulen, @decomp_scratch.size * 2))
                         end
                         written = SnappyCodec.decompress_into(payload, @decomp_scratch.to_unsafe, ulen)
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
