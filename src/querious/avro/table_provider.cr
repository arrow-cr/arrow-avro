require "querious-engine"
require "./arrow"

module Querious
  module Avro
    # `Querious::TableProvider` reading a single Avro OCF file OR a directory
    # prefix of `.avro` files from any `ObjectStore`, with projection pushdown,
    # limit (`fetch`) pushdown, and multi-file parallel scan partitioning.
    class AvroTableProvider
      include TableProvider

      getter store : ::ObjectStore
      getter path : ::String
      getter files : ::Array(::String)
      getter avro_schema : Schema
      getter schema : Columnar::Schema

      def initialize(
        @store : ::ObjectStore,
        @path : ::String,
        files : ::Array(::String)? = nil,
        avro_schema : Schema? = nil,
      )
        @files = files || resolve_files(@store, @path)
        if @files.empty?
          raise SchemaError.new("No Avro files found at #{@path.inspect}")
        end

        @avro_schema = avro_schema || read_header_schema(@store, @files[0])
        @schema = ArrowSchemaMapper.to_arrow(@avro_schema)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def scan(
        projection : ::Array(Int32)?,
        filters : ::Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        AvroScanExec.new(@store, @path, @files, @schema, projection, fetch)
      end

      private def resolve_files(store : ::ObjectStore, path : ::String) : ::Array(::String)
        if store.exists?(path)
          [path]
        else
          prefix = path.empty? || path.ends_with?('/') ? path : "#{path}/"
          listed = store.list(prefix).select { |k| k.ends_with?(".avro") }
          if listed.empty? && !path.ends_with?('/')
            listed = store.list(path).select { |k| k.ends_with?(".avro") }
          end
          listed.sort!
          listed
        end
      end

      private def read_header_schema(store : ::ObjectStore, file_path : ::String) : Schema
        store.open_read(file_path) do |io|
          OcfReader.new(io).schema
        end
      end
    end

    # Physical scan operator for `AvroTableProvider`.
    class AvroScanExec < ExecutionPlan
      getter store : ::ObjectStore
      getter path : ::String
      getter files : ::Array(::String)
      getter full_schema : Columnar::Schema
      getter schema : Columnar::Schema
      getter projection : ::Array(Int32)?
      getter fetch : Int64?
      getter partitions : Int32

      def initialize(
        @store : ::ObjectStore,
        @path : ::String,
        @files : ::Array(::String),
        @full_schema : Columnar::Schema,
        @projection : ::Array(Int32)? = nil,
        @fetch : Int64? = nil,
        @partitions : Int32 = 1,
      )
        raise ArgumentError.new("AvroScanExec partitions must be >= 1, got #{@partitions}") if @partitions < 1
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        if @partitions == 1 && @fetch.nil? && @files.size > 1 && target_partitions > 1
          eff = Math.min(target_partitions, @files.size)
          AvroScanExec.new(@store, @path, @files, @full_schema, @projection, @fetch, partitions: eff)
        else
          self
        end
      end

      def children : ::Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("AvroScanExec partition #{partition} out of range 0...#{@partitions}")
        end

        part_files = if @partitions == 1
                       @files
                     else
                       total = @files.size
                       base = total // @partitions
                       rem = total % @partitions
                       start = partition * base + Math.min(partition, rem)
                       len = base + (partition < rem ? 1 : 0)
                       len > 0 ? @files[start, len] : [] of ::String
                     end

        store = @store
        projection = @projection
        fetch = @fetch
        out_schema = @schema
        pool = context.memory_pool

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          emitted = 0_i64
          part_files.each do |file_path|
            break if sender.cancelled?
            break if fetch && emitted >= fetch

            remaining = fetch ? (fetch - emitted) : nil
            store.open_read(file_path) do |io|
              reader = AvroBatchReader.new(io, pool: pool, projection: projection)
              reader.each_batch(fetch: remaining) do |batch|
                if sender.cancelled?
                  batch.release
                  break
                end
                begin
                  context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
                rescue ex
                  batch.release
                  raise ex
                end
                emitted += batch.row_count.to_i64
                unless sender.send(batch)
                  break
                end
                break if fetch && emitted >= fetch
              end
            end
          end
          sender.send(Watermark::MAX)
        end
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["AvroScanExec: #{@path.inspect} files=#{@files.size}"]
        parts << "partitions=#{@partitions}" if @partitions > 1
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end
    end
  end
end
