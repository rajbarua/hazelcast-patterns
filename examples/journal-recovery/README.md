# Journal recovery

An IMap can be used as a Streaming Source for a Jet job. A map journal keeps a bounded history of changes for each partition. When a writer fills that history, newer changes displace older ones resulting in loss of events for the consumers. A job that falls behind can miss changes even while the data it needs is still in the map.

Size the journal to retain changes long enough for the job to consume them. If the job detects a gap, it can query the affected partition for orders updated since its last observation, allowing a margin for clock skew.

This example shows how a consumer can detect a gap, recover the latest quantities for retained orders, and continue processing live updates.

## Run it

Use JDK 21 and Maven 3.9 or newer. From this directory, run the walkthrough on one embedded Hazelcast 5.7.0 Community Edition member.

```sh
mvn compile exec:exec
```

Look for these lines among the Hazelcast logs.

```text
Recovered order-2 quantity: 4
Latest order-3 quantity: 2
```

## Follow the missing order

Start with [JournalRecovery.java](src/main/java/com/hz/patterns/recovery/JournalRecovery.java). Once the job processes the first order, the walkthrough suspends it. Jet saves the journal position and the last observed update time for each partition in a snapshot. While the job is suspended, the producer writes order-2 once and order-3 three times. The example uses one partition with two journal slots, so only the last two changes to order-3 survive. The entry for order-2 is still in the source map.

```mermaid
flowchart TB
    orders[("orders IMap")]
    journal["Partition journal"]
    subgraph job["Recovery job"]
        source["Read from the saved position"]
        gap{"Earlier events lost?"}
        scan["Read orders updated at or after the cutoff<br/>in the affected partition"]
        event["Use the journal entry"]
        merge["Keep the highest revision per order ID"]
        source --> event
        source --> gap
        gap -->|Yes| scan
        scan --> merge
        event --> merge
    end
    orders -->|Adds and updates| journal
    journal --> source
    orders -.->|Current entries| scan
    merge --> view[("order-quantities IMap")]
```

On resume, `mapJournalEntries` flags the first emitted entry after the gap with `isAfterLostEvents()`. Its key identifies the affected partition. Every journal entry still flows to the sink. On a gap, the recovery branch also queries current values whose producer-assigned `updatedAtMillis` is at least the previous observed update time for that partition minus 30 seconds. If there is no previous observation, it uses the flagged entry’s timestamp minus the same margin. There is no upper bound, so a newer correction remains eligible. This scan can return order-3 at revision 3 even though the consumer is still catching up on older events. The sink merges by order ID and keeps the highest revision, so overlapping deliveries produce one current quantity per order. The producer assigns increasing revisions to each order, and a given revision always represents the same quantity. [OrderQuantity.java](src/main/java/com/hz/patterns/recovery/OrderQuantity.java)

The revision determines which update wins regardless of when Jet processes it. The query materializes the matching entries in memory. A retained order backdated beyond the margin can be missed. The timestamp is a query field, so recovery does not depend on Jet watermarks. The view covers adds and updates. A scan can recover only values the source still holds. An overwritten intermediate quantity or an order created and deleted entirely during the gap can disappear from both the map and the retained history. Propagating deletions would require separate evidence such as a retained deletion record.

## Explore with the tests

```sh
mvn verify
```

The integration test overflows the journal while the consumer is suspended. It checks the inclusive cutoff, an order just below it, a newer order beyond the first surviving timestamp, a transient order deleted during the gap, and a fresh update after recovery. A second test feeds older and duplicate revisions to the sink's merge function. [JournalRecoveryTest.java](src/test/java/com/hz/patterns/recovery/JournalRecoveryTest.java)

[Map journal workflow](../map-journal-workflow/README.md) · [All examples](../../README.md#examples)
