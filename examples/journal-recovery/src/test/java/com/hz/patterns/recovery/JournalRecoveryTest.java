package com.hz.patterns.recovery;

import com.hazelcast.jet.core.JobStatus;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static com.hz.patterns.recovery.JournalRecovery.*;
import static org.junit.jupiter.api.Assertions.*;

class JournalRecoveryTest {
    @Test
    void restoresAnOverwrittenEntryAndContinuesWithLiveUpdates() throws InterruptedException {
        var member = startMember();
        try {
            var orders = member.<String, OrderQuantity>getMap(ORDERS);
            var view = member.<String, OrderQuantity>getMap(VIEW);
            var job = startJob(member);
            long anchor = 1_000_000L;
            long cutoff = anchor - RECOVERY_MARGIN_MILLIS;
            var first = new OrderQuantity(1, 5, anchor);
            orders.set("seed", first);
            await("seed", () -> first.equals(view.get("seed")));
            job.suspend();
            await("suspension", () -> job.getStatus() == JobStatus.SUSPENDED);

            var boundary = new OrderQuantity(1, 4, cutoff);
            orders.set("lost", boundary);
            orders.set("too-old", new OrderQuantity(1, 7, cutoff - 1));
            var newer = new OrderQuantity(1, 6, anchor + 200_000);
            orders.set("newer", newer);
            orders.set("transient", first);
            orders.delete("transient");
            orders.set("overlap", new OrderQuantity(1, 5, anchor + 100_000));
            var corrected = new OrderQuantity(2, 1, anchor + 101_000);
            orders.set("overlap", corrected);
            job.resume();

            await("partition recovery", () -> boundary.equals(view.get("lost"))
                    && newer.equals(view.get("newer"))
                    && corrected.equals(view.get("overlap")));
            var live = new OrderQuantity(3, 9);
            orders.set("overlap", live);
            await("live revision", () -> live.equals(view.get("overlap")));
            assertEquals(Map.of("seed", first, "lost", boundary, "newer", newer, "overlap", live), Map.copyOf(view));
        } finally {
            member.shutdown();
        }
    }

    @Test
    void olderAndRepeatedRevisionsPreserveTheRecoveredValue() {
        var latest = new OrderQuantity(2, 1);
        assertEquals(latest, OrderQuantity.latest(latest, new OrderQuantity(1, 5)));
        assertEquals(latest, OrderQuantity.latest(latest, latest));
    }
}
