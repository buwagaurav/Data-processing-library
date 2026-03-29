# Data Processing Library

## Overview

This project implements a small, reusable library for processing streams of events and computing aggregated statistics per `id`.

The goal was to keep the solution simple and readable while still handling:

* Large input streams (without loading everything into memory)
* Concurrent processing
* Data correctness (validation + deduplication)

---

## Input

```java
Event(String id, long timestamp, double value);
```

### Data Characteristics

* Events may arrive out of order
* Duplicate events may exist (`id + timestamp`)
* Some events may be invalid (negative values or `NaN`)

---

## Output

For each unique `id`, the following metrics are computed:

* Count of valid events
* Minimum timestamp
* Maximum timestamp
* Average value

---

## Example

**Input:**

```
A, 1000, 10
A, 900, 5
A, 1000, 10   (duplicate)
A, 1100, -3   (invalid)
```

**Output:**

```
A → count=2, min=900, max=1000, avg=7.5
```

---

## Running the Project

```bash
mvn clean install
mvn test
```

---

## Running the Application (Demo)

A simple `Main` class is included to demonstrate how the library can be used.

### Run using Maven

```
mvn compile
mvn exec:java -Dexec.mainClass="com.dataprocessing.Main"
```
---
## Design Overview

### Streaming Processing

The input is processed as a `Stream<Event>`, allowing events to be handled one at a time without loading the full dataset into memory. 
This makes the solution suitable for large inputs.

---

### Concurrency

The solution supports parallel execution using `parallelStream()`.

* A `ConcurrentHashMap` is used to store per-id aggregations
* Each key maps to a `StatsAccumulator`
* Updates inside the accumulator are synchronized to ensure thread safety

This ensures correctness even when multiple threads update the same `id`.

---

### Deduplication

Duplicates are identified using `(id, timestamp)`.

* Each `id` maintains a set of seen timestamps
* Only the first occurrence is processed

**Tradeoff:**
This approach guarantees correctness but increases memory usage with high-cardinality data.

---

### Aggregation

Each `id` is associated with a `StatsAccumulator` which maintains:

* count
* sum of values
* minimum timestamp
* maximum timestamp

The average is computed during final conversion.

---

## Complexity

* **Time Complexity:** O(N)
* **Space Complexity:** O(U + D)

Where:

* U = number of unique ids
* D = number of unique `(id, timestamp)` pairs

---

## Edge Cases Covered

* Empty input stream
* All events invalid
* Duplicate-only input
* Single event

---

## Assumptions

* Deduplication is strictly based on `(id, timestamp)`
* The first occurrence of a duplicate is retained
* The input stream is finite

---

## Limitations and Improvements

* Deduplication storage can grow large for high-cardinality streams
* Could be improved using bounded caches (e.g., LRU or TTL-based eviction)
* Synchronization in `StatsAccumulator` may cause contention under heavy load

  * This can be optimized using lock-free primitives like `LongAdder`

---

## Notes

The focus of this implementation is correctness, clarity, and safe concurrency rather than aggressive micro-optimizations.

A simple `Main` class is included for demonstration purposes and is not required for using the library.
