package com.dataprocessing;

/**
 * Represents the aggregated statistics for a specific event ID.
 * 
 * @param count        Total count of valid events.
 * @param minTimestamp The minimum timestamp observed.
 * @param maxTimestamp The maximum timestamp observed.
 * @param mean         The arithmetic mean (average) of the values.
 */
public record EventStatistics(long count, long minTimestamp, long maxTimestamp, double mean) {
}
