module Arrow
  module Avro
    # :nodoc:
    # Linear-time suffix sorting by induced sorting (SA-IS, Nong, Zhang and Chan 2009).
    module SuffixArray
      extend self

      # Sorts the suffixes of `text`, whose values are in `0...alphabet`, into `order`.
      # Shorter suffixes come before those they are a prefix of.
      def sort(text : Pointer(T), size : Int32, alphabet : Int32, order : Pointer(Int32)) : Nil forall T
        return if size == 0
        if size == 1
          order[0] = 0
          return
        end
        # Whether each suffix is smaller than the next one ("S-type").
        smaller = Pointer(UInt8).malloc(size)
        smaller[size - 1] = 0_u8
        i = size - 2
        while i >= 0
          smaller[i] = text[i] < text[i + 1] || (text[i] == text[i + 1] && smaller[i + 1] == 1) ? 1_u8 : 0_u8
          i -= 1
        end
        counts = Slice(Int32).new(alphabet)
        size.times { |k| counts.to_unsafe[text[k]] += 1 }
        buckets = Slice(Int32).new(alphabet)

        # Sort the substrings between the starts of S-type runs ("LMS").
        order.map!(size) { -1 }
        bucket_ends(counts, buckets)
        i = 1
        while i < size
          if leftmost?(smaller, i)
            bucket = text[i]
            order[buckets.to_unsafe[bucket] -= 1] = i
          end
          i += 1
        end
        induce(text, size, order, smaller, counts, buckets)

        # Name them in order, and sort the suffixes at their starts by those names.
        found = 0
        size.times do |k|
          pos = order[k]
          if pos > 0 && leftmost?(smaller, pos)
            order[found] = pos
            found += 1
          end
        end
        i = found
        while i < size
          order[i] = -1
          i += 1
        end
        names = 0
        previous = -1
        found.times do |k|
          pos = order[k]
          names += 1 if previous < 0 || !same_substring?(text, size, smaller, previous, pos)
          order[found + (pos >> 1)] = names - 1
          previous = pos
        end
        reduced = order + (size - found)
        i = size - 1
        filled = size - 1
        while i >= found
          if order[i] >= 0
            order[filled] = order[i]
            filled -= 1
          end
          i -= 1
        end
        if names < found
          sort(reduced, found, names, order)
        else
          found.times { |k| order[reduced[k]] = k }
        end
        at = 0
        i = 1
        while i < size
          if leftmost?(smaller, i)
            reduced[at] = i
            at += 1
          end
          i += 1
        end
        found.times { |k| order[k] = reduced[order[k]] }
        i = found
        while i < size
          order[i] = -1
          i += 1
        end

        # Sort all suffixes from the now sorted ones.
        bucket_ends(counts, buckets)
        i = found - 1
        while i >= 0
          pos = order[i]
          order[i] = -1
          order[buckets.to_unsafe[text[pos]] -= 1] = pos
          i -= 1
        end
        induce(text, size, order, smaller, counts, buckets)
      end

      @[AlwaysInline]
      private def leftmost?(smaller : Pointer(UInt8), i : Int32) : Bool
        i > 0 && smaller[i] == 1 && smaller[i - 1] == 0
      end

      private def bucket_starts(counts : Slice(Int32), buckets : Slice(Int32)) : Nil
        sum = 0
        counts.each_with_index do |count, i|
          buckets[i] = sum
          sum += count
        end
      end

      private def bucket_ends(counts : Slice(Int32), buckets : Slice(Int32)) : Nil
        sum = 0
        counts.each_with_index do |count, i|
          sum += count
          buckets[i] = sum
        end
      end

      # Places the remaining suffixes by those that follow them.
      private def induce(text : Pointer(T), size : Int32, order : Pointer(Int32), smaller : Pointer(UInt8), counts : Slice(Int32), buckets : Slice(Int32)) : Nil forall T
        bucket_starts(counts, buckets)
        next_free = buckets.to_unsafe
        # The end of the text is smaller than everything.
        last = text[size - 1]
        order[next_free[last]] = size - 1
        next_free[last] += 1
        i = 0
        while i < size
          pos = order[i] - 1
          if pos >= 0 && smaller[pos] == 0
            bucket = text[pos]
            order[next_free[bucket]] = pos
            next_free[bucket] += 1
          end
          i += 1
        end
        bucket_ends(counts, buckets)
        i = size - 1
        while i >= 0
          pos = order[i] - 1
          if pos >= 0 && smaller[pos] == 1
            order[next_free[text[pos]] -= 1] = pos
          end
          i -= 1
        end
      end

      private def same_substring?(text : Pointer(T), size : Int32, smaller : Pointer(UInt8), a : Int32, b : Int32) : Bool forall T
        i = 0
        loop do
          return false if a + i >= size || b + i >= size
          return false if text[a + i] != text[b + i] || smaller[a + i] != smaller[b + i]
          if i > 0
            ends = leftmost?(smaller, a + i)
            return ends if ends || leftmost?(smaller, b + i)
          end
          i += 1
        end
      end
    end
  end
end
