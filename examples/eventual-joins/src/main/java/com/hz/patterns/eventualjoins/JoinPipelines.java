package com.hz.patterns.eventualjoins;

import com.hazelcast.jet.Traversers;
import com.hazelcast.jet.pipeline.Pipeline;
import com.hazelcast.jet.pipeline.ServiceFactories;
import com.hazelcast.jet.pipeline.Sinks;
import com.hazelcast.jet.pipeline.Sources;
import com.hazelcast.jet.pipeline.StreamStage;
import com.hz.patterns.eventualjoins.ProductJoinState.Event;
import com.hz.patterns.eventualjoins.ProductJoinState.OrderArrived;
import com.hz.patterns.eventualjoins.ProductJoinState.ProductArrived;
import com.hz.patterns.eventualjoins.ProductLookup.RetryPolicy;

import java.time.Duration;
import java.util.Map;

import static com.hazelcast.jet.Util.entry;
import static com.hazelcast.jet.pipeline.JournalInitialPosition.START_FROM_OLDEST;
import static com.hz.patterns.eventualjoins.EventualJoins.ORDERS;
import static com.hz.patterns.eventualjoins.EventualJoins.PRODUCTS;
import static com.hz.patterns.eventualjoins.EventualJoins.RESULTS;
import static com.hz.patterns.eventualjoins.EventualJoins.STREAM_RESULTS;

final class JoinPipelines {
    static final long JOIN_TTL_MILLIS = Duration.ofMinutes(10).toMillis();
    static final long ALLOWED_LAG_MILLIS = Duration.ofSeconds(30).toMillis();

    private JoinPipelines() {
    }

    static Pipeline lookupWithRetry(RetryPolicy policy) {
        var lookups = ServiceFactories.sharedService(
                context -> new ProductLookup(context.hazelcastInstance().getMap(PRODUCTS), policy),
                ProductLookup::close);

        Pipeline pipeline = Pipeline.create();
        pipeline.readFrom(Sources.<String, OrderArrived>mapJournal(ORDERS, START_FROM_OLDEST))
                .withoutTimestamps()
                // Pending retries occupy a slot, but completed lookups can emit in any order.
                .mapUsingServiceAsync(lookups, 8, false, (lookup, order) ->
                        lookup.find(order.getValue().productId()).thenApply(result -> entry(order.getKey(), result)))
                .writeTo(Sinks.map(RESULTS));
        return pipeline;
    }

    static Pipeline statefulStreamJoin() {
        Pipeline pipeline = Pipeline.create();
        StreamStage<Event> orders = pipeline.readFrom(Sources.<String, OrderArrived>mapJournal(ORDERS, START_FROM_OLDEST))
                .withTimestamps(order -> order.getValue().submittedAtMillis(), ALLOWED_LAG_MILLIS)
                .map(Map.Entry::getValue);
        StreamStage<Event> products = pipeline.readFrom(Sources.<String, ProductArrived>mapJournal(PRODUCTS, START_FROM_OLDEST))
                .withTimestamps(product -> product.getValue().updatedAtMillis(), ALLOWED_LAG_MILLIS)
                .map(Map.Entry::getValue);

        orders.merge(products)
                .groupingKey(Event::productId)
                // An unmatched event updates the state and emits nothing until a match arrives.
                .mapStateful(JOIN_TTL_MILLIS, ProductJoinState::new,
                        (state, productId, event) -> state.accept(event), null)
                // A single product event can complete several orders because they were waiting for the product.
                .flatMap(Traversers::traverseIterable)
                .writeTo(Sinks.map(STREAM_RESULTS));
        return pipeline;
    }
}
