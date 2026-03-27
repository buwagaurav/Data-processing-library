package com.dataprocessing;

import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class DataProcessor {

    /**
     * Processes a stream of domain events and returns aggregated statistics per ID.
     * The aggregation is thread safe, correctly handles duplicates, and is memory efficient.
     *
     * @param events The input stream of events
     * @return A map of event ID to its aggregated statistics
     */
    public static Map<String, EventStatistics> process(Stream<Event> events) {
        return events.filter(DataProcessor::isValid)
                .collect(Collectors.groupingByConcurrent(
                        Event::id,
                        Collector.of(
                                EventAggregator::new,
                                EventAggregator::accumulate,
                                EventAggregator::combine,
                                EventAggregator::finish,
                                Collector.Characteristics.CONCURRENT,
                                Collector.Characteristics.UNORDERED
                        )
                ));
    }

    private static boolean isValid(Event event) {
        return event != null
                && event.id() != null
                && !Double.isNaN(event.value())
                && event.value() >= 0.0;
    }

    /**
     * Stateful accumulator for a specific event ID.
     * Thread safe due to synchronized accumulation.
     */
    static class EventAggregator {
        private long count = 0;
        private long minTimestamp = Long.MAX_VALUE;
        private long maxTimestamp = Long.MIN_VALUE;
        private double sum = 0.0;

        // Custom memory efficient primitive long set to deduplicate timestamps.
        private final PrimitiveLongSet seenTimestamps = new PrimitiveLongSet(16);

        public synchronized void accumulate(Event event) {
            // Because groupingByConcurrent w/ concurrent downstream collector passes the same
            // accumulator instance to multiple threads, this must be synchronized.
            if (seenTimestamps.add(event.timestamp())) {
                count++;
                minTimestamp = Math.min(minTimestamp, event.timestamp());
                maxTimestamp = Math.max(maxTimestamp, event.timestamp());
                sum += event.value();
            }
        }

        public EventAggregator combine(EventAggregator other) {
            // Since this is a concurrent collector, all threads update the same shared
            // container per key, so a combine step is typically not needed.
            // If combine does get called, it likely means the stream is not running in
            // fully concurrent mode. Handling merges correctly (especially with
            // deduplication and out of order events) would require storing extra state,
            // which we intentionally avoid here to keep memory usage low.
            throw new UnsupportedOperationException(
                    "Parallel merging is unsupported. The stream reduction must be fully Concurrent.");
        }

        public EventStatistics finish() {
            double mean = count > 0 ? sum / count : 0.0;
            long min = count > 0 ? minTimestamp : 0;
            long max = count > 0 ? maxTimestamp : 0;
            return new EventStatistics(count, min, max, mean);
        }
    }

    /**
     * A memory-efficient open-addressing hash set for primitive longs.
     */
    static class PrimitiveLongSet {
        private static final long EMPTY = Long.MIN_VALUE;
        private boolean hasMinVal = false;
        private long[] table;
        private int size;
        private int capacity;

        public PrimitiveLongSet(int initialCapacity) {
            this.capacity = 1;
            while (this.capacity < initialCapacity) {
                this.capacity <<= 1;
            }
            this.table = new long[this.capacity];
            Arrays.fill(this.table, EMPTY);
            this.size = 0;
        }

        public boolean add(long value) {
            if (value == EMPTY) {
                if (hasMinVal) return false;
                hasMinVal = true;
                return true;
            }
            if (size >= capacity * 0.75) {
                resize();
            }
            int mask = capacity - 1;
            int idx = (int) (hash(value) & mask);
            while (table[idx] != EMPTY) {
                if (table[idx] == value) {
                    return false; // Already explicitly exists, it's a duplicate
                }
                idx = (idx + 1) & mask;
            }
            table[idx] = value;
            size++;
            return true;
        }

        // It’s a bit-mixing function inspired by MurmurHash3 that ensures uniform distribution of keys,
        // reducing collisions and improving performance of hash-based data structures.

        private long hash(long key) {
            key ^= (key >>> 33);
            key *= 0xff51afd7ed558ccdL;
            key ^= (key >>> 33);
            key *= 0xc4ceb9fe1a85ec53L;
            key ^= (key >>> 33);
            return key;
        }

        private void resize() {
            int newCapacity = capacity << 1;
            long[] oldTable = table;
            table = new long[newCapacity];
            Arrays.fill(table, EMPTY);
            capacity = newCapacity;
            size = 0;
            for (long val : oldTable) {
                if (val != EMPTY) {
                    addInternal(val); // rehash without resizing checks
                }
            }
        }

        private void addInternal(long value) {
            int mask = capacity - 1;
            int idx = (int) (hash(value) & mask);
            while (table[idx] != EMPTY) {
                idx = (idx + 1) & mask;
            }
            table[idx] = value;
            size++;
        }
    }
}
