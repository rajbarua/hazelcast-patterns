package com.hz.patterns.eventualjoins;

import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.map.IMap;
import com.hz.patterns.eventualjoins.ProductJoinState.OrderArrived;
import com.hz.patterns.eventualjoins.ProductJoinState.ProductArrived;
import com.hz.patterns.eventualjoins.ProductLookup.RetryPolicy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutionException;

import static com.hz.patterns.eventualjoins.EventualJoins.*;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

class EventualJoinsTest {
    private HazelcastInstance member;
    private IMap<String, OrderArrived> orders;
    private IMap<String, ProductArrived> products;
    private IMap<String, JoinResult> results;
    private Job job;

    @BeforeEach
    void startMember() {
        member = Hazelcast.newHazelcastInstance(memberConfig().setProperty("hazelcast.partition.count", "1"));
        orders = member.getMap(ORDERS);
        products = member.getMap(PRODUCTS);
        results = member.getMap(RESULTS);
    }

    @AfterEach
    void stopMember() {
        try {
            if (job != null) {
                job.cancel();
            }
        } finally {
            member.shutdown();
        }
    }

    @Test
    void readyOrderCanFinishWhileAnEarlierOrderWaitsForItsProduct() throws InterruptedException {
        products.put("pen", new ProductArrived("pen", "Fountain pen"));
        job = member.getJet().newJob(JoinPipelines.lookupWithRetry(new RetryPolicy(20, 100, 800)));
        orders.put("late", new OrderArrived("book", "late"));
        await("first lookup for the missing book", () -> products.getLocalMapStats().getGetOperationCount() > 0);

        orders.put("ready", new OrderArrived("pen", "ready"));
        assertEquals(new JoinResult("Fountain pen", 1), resultFor("ready"));
        assertNull(results.get("late"));

        products.put("book", new ProductArrived("book", "Notebook"));
        JoinResult joined = resultFor("late");
        assertEquals("Notebook", joined.productName());
        assertTrue(joined.attempts() > 1);
        assertEquals(2, results.size());
    }

    @Test
    void missingProductEmitsOnceAtTheAttemptLimit() throws InterruptedException {
        job = member.getJet().newJob(JoinPipelines.lookupWithRetry(new RetryPolicy(3, 20, 40)));
        orders.put("missing", new OrderArrived("book", "missing"));

        JoinResult exhausted = new JoinResult(null, 3);
        assertEquals(exhausted, resultFor("missing"));
        assertEquals(3, products.getLocalMapStats().getGetOperationCount());
        assertEquals("book", orders.get("missing").productId());

        products.put("book", new ProductArrived("book", "Notebook"));
        orders.put("new-order", new OrderArrived("book", "new-order"));
        assertEquals(new JoinResult("Notebook", 1), resultFor("new-order"));
        assertEquals(exhausted, results.get("missing"));
        assertEquals(2, results.size());
    }

    @Test
    void streamJoinCorrelatesBothJournalsWithoutProductLookups() throws InterruptedException {
        results = member.getMap(STREAM_RESULTS);
        orders.put("first-book", new OrderArrived("book", "first-book"));
        orders.put("second-book", new OrderArrived("book", "second-book"));
        orders.put("unmatched", new OrderArrived("unknown", "unmatched"));
        products.put("pen", new ProductArrived("pen", "Fountain pen"));

        job = member.getJet().newJob(JoinPipelines.statefulStreamJoin());
        orders.put("first-pen", new OrderArrived("pen", "first-pen"));
        assertEquals(new JoinResult("Fountain pen", 0), resultFor("first-pen"));
        assertNull(results.get("first-book"));
        assertNull(results.get("second-book"));

        products.put("book", new ProductArrived("book", "Notebook"));
        assertEquals(new JoinResult("Notebook", 0), resultFor("first-book"));
        assertEquals(new JoinResult("Notebook", 0), resultFor("second-book"));

        orders.put("third-book", new OrderArrived("book", "third-book"));
        assertEquals(new JoinResult("Notebook", 0), resultFor("third-book"));
        assertNull(results.get("unmatched"));
        assertEquals(4, results.size());
        assertEquals(0, products.getLocalMapStats().getGetOperationCount());
    }

    @Test
    void idleProductLosesItsWaitingOrdersWhenBothJournalsAdvance() throws InterruptedException {
        results = member.getMap(STREAM_RESULTS);
        job = member.getJet().newJob(JoinPipelines.statefulStreamJoin());
        long start = 1_000_000;
        long later = start + JoinPipelines.JOIN_TTL_MILLIS + JoinPipelines.ALLOWED_LAG_MILLIS + 10_000;
        orders.put("waiting", new OrderArrived("book", "waiting", start));

        // Both sides of the merge must advance before its watermark can pass the TTL.
        orders.put("clock", new OrderArrived("pen", "clock", later));
        products.put("pen", new ProductArrived("pen", "Pen", later));
        resultFor("clock");
        await("join watermark past expiry", () -> job.getMetrics().filter("vertex", "map-stateful-keyed")
                .get("lastForwardedWm").stream().anyMatch(m -> m.value() > start + JoinPipelines.JOIN_TTL_MILLIS));

        products.put("book", new ProductArrived("book", "Notebook", later));
        orders.put("fresh", new OrderArrived("book", "fresh", later));
        assertEquals("Notebook", resultFor("fresh").productName());
        assertNull(results.get("waiting"));
    }

    @Test
    void closingTheServiceSettlesPendingWork() throws Exception {
        var lookup = new ProductLookup(products, new RetryPolicy(2, 30_000, 30_000));
        try (lookup) {
            var pending = lookup.find("book");
            var cancelled = lookup.find("pen");
            await("both lookups before shutdown", () -> products.getLocalMapStats().getGetOperationCount() == 2);
            assertTrue(cancelled.cancel(false));
            assertFalse(pending.isDone());

            lookup.close();

            var failure = assertThrows(ExecutionException.class, () -> pending.get(1, SECONDS));
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertTrue(cancelled.isCancelled());
            assertTrue(lookup.find("book").isCompletedExceptionally());
            assertEquals(2, products.getLocalMapStats().getGetOperationCount());
        }
    }

    private JoinResult resultFor(String orderId) throws InterruptedException {
        await("result for " + orderId, () -> results.containsKey(orderId));
        return results.get(orderId);
    }
}
