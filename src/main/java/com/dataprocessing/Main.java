package com.dataprocessing;

import java.util.Map;
import java.util.stream.Stream;

public class Main {
    public static void main(String[] args) {
        System.out.println("Processing sample event stream...");

        // Create a sample stream of domain events
        Stream<Event> eventStream = Stream.of(
                new Event("user-1", 1672531200000L, 10.5), // Valid
                new Event("user-2", 1672531201000L, 20.0), // Valid
                new Event("user-1", 1672531205000L, 15.0), // Valid
                new Event("user-1", 1672531200000L, 99.9), // Duplicate (same ID & timestamp)
                new Event("user-2", 1672531206000L, -5.0), // Invalid (negative value)
                new Event("user-3", 1672531202000L, Double.NaN) // Invalid (NaN)
        );

        // Process the stream
        Map<String, EventStatistics> results = DataProcessor.process(eventStream);

        // Print the aggregated statistics
        System.out.println("\n--- Aggregation Results ---");
        results.forEach((id, stats) -> {
            System.out.println("ID: " + id);
            System.out.println("  Count:         " + stats.count());
            System.out.println("  Min Timestamp: " + stats.minTimestamp());
            System.out.println("  Max Timestamp: " + stats.maxTimestamp());
            System.out.println("  Mean Value:    " + stats.mean());
            System.out.println();
        });
    }
}
