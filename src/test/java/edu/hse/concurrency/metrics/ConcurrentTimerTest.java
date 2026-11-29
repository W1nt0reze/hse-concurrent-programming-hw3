package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class ConcurrentTimerTest {
    @Test
    void snapshotsContainOnlyCompleteRecords() throws Exception {
        var registry = new MetricsRegistryImpl();
        var timer = registry.timer("work_seconds", Map.of(), 1, 2);
        var start = new CountDownLatch(1);
        try (var workers = Executors.newFixedThreadPool(4)) {
            List<Future<?>> writes = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                writes.add(workers.submit(() -> {
                    start.await();
                    for (int j = 0; j < 5000; j++) timer.record(2);
                    return null;
                }));
            }
            start.countDown();
            do {
                var s = timer.snapshot();
                assertEquals(2 * s.count(), s.totalNanos());
                assertEquals(s.count() == 0 ? 0 : 2, s.maxNanos());
                assertEquals(List.of(0L, s.count(), s.count()), s.cumulativeBuckets());
            } while (writes.stream().anyMatch(task -> !task.isDone()));
            for (var task : writes) task.get();
        }
        assertEquals(20000, timer.snapshot().count());
    }
}
