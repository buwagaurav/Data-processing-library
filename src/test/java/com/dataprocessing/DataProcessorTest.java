package com.dataprocessing;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

public class DataProcessorTest {

    @Test
    void testEmptyStream() {
        Map<String, EventStatistics> result = DataProcessor.process(Stream.empty());
        assertTrue(result.isEmpty());
    }

    @Test
    void testSingleElement() {
        Event e = new Event("A", 1000L, 42.0);
        Map<String, EventStatistics> result = DataProcessor.process(Stream.of(e));

        assertEquals(1, result.size());
        EventStatistics stats = result.get("A");
        assertNotNull(stats);
        assertEquals(1, stats.count());
        assertEquals(1000L, stats.minTimestamp());
        assertEquals(1000L, stats.maxTimestamp());
        assertEquals(42.0, stats.mean(), 0.0001);
    }

    @Test
    void testInvalidEventsDiscarded() {
        Stream<Event> events = Stream.of(
                new Event("A", 1000L, 10.0),
                new Event("A", 2000L, -5.0), // negative
                new Event("A", 3000L, Double.NaN), // NaN
                null, // null event
                new Event(null, 4000L, 20.0), // null id
                new Event("B", 1000L, Double.NaN) // NaN only
        );

        Map<String, EventStatistics> result = DataProcessor.process(events);

        assertEquals(1, result.size());
        EventStatistics stats = result.get("A");
        assertEquals(1, stats.count());
        assertEquals(1000L, stats.minTimestamp());
        assertEquals(1000L, stats.maxTimestamp());
        assertEquals(10.0, stats.mean(), 0.0001);
    }

    @Test
    void testDuplicatesHandled() {
        Stream<Event> events = Stream.of(
                new Event("A", 1000L, 10.0),
                new Event("A", 1000L, 20.0), // Duplicate id + timestamp
                new Event("A", 2000L, 30.0),
                new Event("A", 2000L, 10.0)  // Duplicate id + timestamp
        );

        Map<String, EventStatistics> result = DataProcessor.process(events);

        assertEquals(1, result.size());
        EventStatistics stats = result.get("A");
        assertEquals(2, stats.count());
        assertEquals(1000L, stats.minTimestamp());
        assertEquals(2000L, stats.maxTimestamp());

        double actualSum = stats.mean() * stats.count();
        // Valid combinations sums:
        double sumFirst = 10.0 + 30.0;
        double sumSecond = 10.0 + 10.0;
        double sumThird = 20.0 + 30.0;
        double sumFourth = 20.0 + 10.0;

        assertTrue(actualSum == sumFirst || actualSum == sumSecond || actualSum == sumThird || actualSum == sumFourth,
                "Sum " + actualSum + " must match a valid combination of deduplicated events");
    }

    @Test
    void testMultipleIdsAndOrdering() {
        Stream<Event> events = Stream.of(
                new Event("A", 2000L, 10.0), // Out of order timestamp
                new Event("B", 1000L, 50.0),
                new Event("A", 1000L, 30.0), // Min timestamp for A
                new Event("B", 3000L, 70.0)
        );

        Map<String, EventStatistics> result = DataProcessor.process(events);

        assertEquals(2, result.size());

        EventStatistics statsA = result.get("A");
        assertEquals(2, statsA.count());
        assertEquals(1000L, statsA.minTimestamp());
        assertEquals(2000L, statsA.maxTimestamp());
        assertEquals(20.0, statsA.mean(), 0.0001);

        EventStatistics statsB = result.get("B");
        assertEquals(2, statsB.count());
        assertEquals(1000L, statsB.minTimestamp());
        assertEquals(3000L, statsB.maxTimestamp());
        assertEquals(60.0, statsB.mean(), 0.0001);
    }

    @Test
    void testParallelExecutionUnderLoad() {
        int eventCount = 1_000_000;

        // Generate a large parallel stream of random valid events
        Stream<Event> parallelStream = IntStream.range(0, eventCount).parallel()
                .mapToObj(i -> {
                    String id = "ID-" + (i / 100_000); // 10 unique IDs, 100k events each
                    long ts = 1000L + (i % 1000); // 1000 unique timestamps per ID
                    double val = 1.0;
                    return new Event(id, ts, val);
                });

        Map<String, EventStatistics> result = DataProcessor.process(parallelStream);

        assertEquals(10, result.size());
        for (int i = 0; i < 10; i++) {
            EventStatistics stats = result.get("ID-" + i);
            assertNotNull(stats);
            // Deduplication should leave exactly 1000 events per ID
            assertEquals(1000, stats.count());
            assertEquals(1000L, stats.minTimestamp());
            assertEquals(1999L, stats.maxTimestamp());
            assertEquals(1.0, stats.mean(), 0.0001);
        }
    }

    @Test
    void testExtremeTimestampsMinVal() {
        // Test primitive long set EMPTY marker edge case
        Event e1 = new Event("Edge", Long.MIN_VALUE, 10.0);
        Event e2 = new Event("Edge", Long.MIN_VALUE, 20.0); // duplicate
        Event e3 = new Event("Edge", Long.MAX_VALUE, 30.0);

        Map<String, EventStatistics> result = DataProcessor.process(Stream.of(e1, e2, e3));
        EventStatistics stats = result.get("Edge");
        assertEquals(2, stats.count());
        assertEquals(Long.MIN_VALUE, stats.minTimestamp());
        assertEquals(Long.MAX_VALUE, stats.maxTimestamp());
        assertEquals(20.0, stats.mean(), 0.0001);
    }
}
