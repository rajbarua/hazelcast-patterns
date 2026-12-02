package com.hz.patterns.recovery;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.Traversers;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.config.ProcessingGuarantee;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.pipeline.Pipeline;
import com.hazelcast.jet.pipeline.ServiceFactories;
import com.hazelcast.jet.pipeline.Sinks;
import com.hazelcast.jet.pipeline.Sources;
import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicates;

import java.io.Serializable;
import java.time.Duration;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static com.hazelcast.jet.Util.entry;
import static com.hazelcast.jet.pipeline.JournalInitialPosition.START_FROM_OLDEST;

public final class JournalRecovery {
    static final String ORDERS = "orders";
    static final String VIEW = "order-quantities";

    static final long RECOVERY_MARGIN_MILLIS = Duration.ofSeconds(30).toMillis();

    private record Observation(int partitionId, String key, long updatedAtMillis, boolean afterGap)
            implements Serializable {}

    private record RecoveryQuery(String partitionKey, long fromMillis) implements Serializable {}

    public static void main(String[] args) throws InterruptedException {
        HazelcastInstance member = startMember();
        try {
            IMap<String, OrderQuantity> orders = member.getMap(ORDERS);
            IMap<String, OrderQuantity> view = member.getMap(VIEW);
            Job job = startJob(member);
            orders.set("order-1", new OrderQuantity(1, 3));
            await("first order", () -> view.containsKey("order-1"));

            // Suspension snapshots the journal position. The producer can keep writing.
            job.suspend();
            await("suspension", () -> job.getStatus() == JobStatus.SUSPENDED);
            orders.set("order-2", new OrderQuantity(1, 4));
            orders.set("order-3", new OrderQuantity(1, 8));
            orders.set("order-3", new OrderQuantity(2, 6));
            var corrected = new OrderQuantity(3, 2);
            orders.set("order-3", corrected);

            job.resume();
            await("recovered orders", () -> view.containsKey("order-2")
                    && corrected.equals(view.get("order-3")));
            System.out.println("Recovered order-2 quantity: " + view.get("order-2").quantity());
            System.out.println("Latest order-3 quantity: " + view.get("order-3").quantity());
        } finally {
            member.shutdown();
        }
    }

    static Job startJob(HazelcastInstance member) {
        var sourceMap = ServiceFactories.sharedService(
                ctx -> ctx.hazelcastInstance().<String, OrderQuantity>getMap(ORDERS)).toNonCooperative();
        Pipeline pipeline = Pipeline.create();
        var changes = pipeline.readFrom(Sources.<String, OrderQuantity>mapJournalEntries(ORDERS, START_FROM_OLDEST))
                .withoutTimestamps();
        var partitions = ServiceFactories.sharedService(ctx -> ctx.hazelcastInstance().getPartitionService());
        var recovered = changes.mapUsingService(partitions, (service, change) -> new Observation(
                        service.getPartition(change.getKey()).getPartitionId(), change.getKey(),
                        change.getValue().updatedAtMillis(), change.isAfterLostEvents()))
                .groupingKey(Observation::partitionId)
                // One timestamp per partition. Keep it across suspension, however long the producer is idle.
                .mapStateful(() -> new long[]{-1L}, (previous, partitionId, event) -> {
                    long anchor = previous[0] >= 0 ? previous[0] : event.updatedAtMillis();
                    previous[0] = event.updatedAtMillis();
                    return event.afterGap()
                            ? new RecoveryQuery(event.key(), Math.max(0L, anchor - RECOVERY_MARGIN_MILLIS))
                            : null;
                })
                .flatMapUsingService(sourceMap, (orders, query) -> {
                    long from = query.fromMillis();
                    var partition = Predicates.<String, OrderQuantity>partitionPredicate(
                            query.partitionKey(), e -> e.getValue().updatedAtMillis() >= from);
                    return Traversers.traverseIterable(orders.entrySet(partition));
                });

        changes.map(change -> entry(change.getKey(), change.getValue()))
                .merge(recovered)
                .writeTo(Sinks.mapWithMerging(VIEW, OrderQuantity::latest));
        return member.getJet().newJob(pipeline, new JobConfig()
                .setProcessingGuarantee(ProcessingGuarantee.AT_LEAST_ONCE));
    }

    /**
     * Create a single member cluster with a single partition and journal capacity of 2. 
     * The small journal capacity makes it easy to reproduce the journal gap.
     */
    static HazelcastInstance startMember() {
        Config config = new Config().setClusterName("journal-recovery-" + UUID.randomUUID());
        config.setProperty("hazelcast.phone.home.enabled", "false");
        // A single partition with two slots makes the journal gap reproducible for any order IDs. 
        // Default partition count is 271, which is too many for a small example.
        config.setProperty("hazelcast.partition.count", "1");
        config.getMapConfig(ORDERS).getEventJournalConfig().setEnabled(true).setCapacity(2);
        config.getJetConfig().setEnabled(true);
        var network = config.getNetworkConfig().setPort(0);
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        network.getJoin().getAutoDetectionConfig().setEnabled(false);
        network.getJoin().getMulticastConfig().setEnabled(false);
        return Hazelcast.newHazelcastInstance(config);
    }

    static void await(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("Timed out waiting for " + description);
            }
            Thread.sleep(20);
        }
    }
}
