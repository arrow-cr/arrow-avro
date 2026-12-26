require "./codec"

module Arrow
  module Avro
    # :nodoc:
    # Container file of Avro 1.2, whose schema is in a footer and whose blocks do not
    # tell their size.
    class LegacyFile
      MAGIC        = Bytes['O'.ord, 'b'.ord, 'j'.ord, 0]
      FOOTER_BLOCK = -1_i64

      # The entries of the footer, under the names used since Avro 1.3.
      getter metadata = {} of ::String => Bytes
      getter sync_marker : Bytes
      getter schema : Schema

      @data : IO::Memory

      # Reads the rest of `io`, from which the magic has been read.
      def initialize(io : IO)
        @data = IO::Memory.new(io.getb_to_end, writable: false)
        read_footer
        @sync_marker = entry("sync")
        raise CodecError.new("Avro 1.2 sync marker has #{@sync_marker.size} bytes") unless @sync_marker.size == 16
        codec = @metadata["codec"]?
        raise CodecError.new("Unsupported Avro 1.2 codec: #{::String.new(codec).inspect}") if codec && codec != "null".to_slice
        @schema = Schema.parse(::String.new(entry("schema")))
        @metadata["avro.schema"] = entry("schema")
      end

      # Returns the number of records of the next block and their bytes.
      def next_block : {Int64, Bytes}?
        while @data.pos < @data.bytesize
          sync = BinaryDecoder.read_exact(@data, 16, "sync marker")
          raise CodecError.new("Avro OCF sync marker mismatch") unless sync == @sync_marker
          count = BinaryDecoder.read_zigzag_long(@data)
          if count == FOOTER_BLOCK
            skip_footer
          elsif count < 0
            raise CodecError.new("Invalid negative OCF block object_count: #{count}")
          elsif count > 0
            BinaryDecoder.check_zero_width_count(count, @schema)
            start = @data.pos
            count.times { BinaryDecoder.skip(@data, @schema) } unless @schema.zero_width?
            return {count, @data.to_slice[start...@data.pos]}
          end
        end
      end

      private def skip_footer : Nil
        size = BinaryDecoder.read_zigzag_long(@data)
        raise CodecError.new("Invalid Avro 1.2 footer of #{size} bytes") unless 0 <= size <= @data.bytesize - @data.pos
        @data.pos += size
      end

      # The file ends with the size of the footer, including the size itself.
      private def read_footer : Nil
        bytes = @data.to_slice
        raise CodecError.new("Truncated Avro 1.2 file") if bytes.size < 4
        size = IO::ByteFormat::BigEndian.decode(UInt32, bytes[bytes.size - 4, 4])
        raise CodecError.new("Invalid Avro 1.2 footer of #{size} bytes") if size > bytes.size
        footer = IO::Memory.new(bytes[bytes.size - size.to_i32, size.to_i32], writable: false)
        while (count = BinaryDecoder.read_zigzag_long(footer)) != 0
          raise CodecError.new("Invalid Avro 1.2 footer entry count: #{count}") if count == Int64::MIN
          BinaryDecoder.read_zigzag_long(footer) if count < 0
          count.abs.times do
            key = BinaryDecoder.read_string(footer)
            @metadata[key] = BinaryDecoder.read_bytes(footer)
          end
        end
      end

      private def entry(key : ::String) : Bytes
        @metadata[key]? || raise CodecError.new("Avro 1.2 footer has no #{key.inspect} entry")
      end
    end
  end
end
