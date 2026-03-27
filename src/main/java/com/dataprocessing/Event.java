package com.dataprocessing;

/**
 * Represents a domain event arriving in the stream.
 * 
 * @param id        The unique identifier for the event group.
 * @param timestamp The epoch milliseconds timestamp of the event.
 * @param value     The value of the event.
 */
public record Event(String id, long timestamp, double value) {
}
