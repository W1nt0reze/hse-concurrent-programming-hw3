package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

public class MetricsRegistryImpl implements MetricsRegistry {
    private final Object lock = new Object();
    private final Map<MetricId, Object> metrics = new HashMap<>();
    private final Map<String, long[]> timerBounds = new HashMap<>();
    private final List<Subscription> subscriptions = new ArrayList<>();

    private static final class EventCounter implements Counter {
        private final LongAdder value = new LongAdder();
        public void increment() { value.increment(); }
        public long count() { return value.sum(); }
    }

    private static final class CurrentGauge implements Gauge {
        private final AtomicLong value = new AtomicLong();
        public void set(long value) { this.value.set(value); }
        public long get() { return value.get(); }
    }

    private static final class Histogram implements Timer {
        final long[] bounds;
        final AtomicReference<TimerSnapshot> state;

        Histogram(long[] bounds) {
            this.bounds = bounds;
            state = new AtomicReference<>(new TimerSnapshot(0, 0, 0, Collections.nCopies(bounds.length + 1, 0L)));
        }

        public void record(long nanos) {
            if (nanos < 0) throw new IllegalArgumentException("Negative duration");
            state.updateAndGet(old -> {
                var buckets = new ArrayList<>(old.cumulativeBuckets());
                for (int i = 0; i < bounds.length; i++) {
                    if (nanos <= bounds[i]) buckets.set(i, buckets.get(i) + 1);
                }
                long count = old.count() + 1;
                buckets.set(bounds.length, count);
                return new TimerSnapshot(count, old.totalNanos() + nanos, Math.max(old.maxNanos(), nanos), buckets);
            });
        }

        public TimerSnapshot snapshot() { return state.get(); }
    }

    public Counter counter(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        if (!name.endsWith("_total")) throw new IllegalArgumentException(name);
        return (Counter) register(id, MetricType.COUNTER, null);
    }

    public Gauge gauge(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        for (String suffix : List.of("_total", "_seconds", "_count", "_sum", "_bucket")) {
            if (name.endsWith(suffix)) throw new IllegalArgumentException(name);
        }
        return (Gauge) register(id, MetricType.GAUGE, null);
    }

    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        long[] bounds = upperBoundsNanos.clone();
        var id = new MetricId(name, tags);
        if (!name.endsWith("_seconds") || bounds.length < 1 || bounds.length > 20)
            throw new IllegalArgumentException("Invalid timer name or bucket count");
        long previous = -1;
        for (long bound : bounds) {
            if (bound <= previous) throw new IllegalArgumentException("Invalid bucket boundary");
            previous = bound;
        }
        return (Timer) register(id, MetricType.TIMER, bounds);
    }

    private Object register(MetricId id, MetricType type, long[] bounds) {
        List<Subscription> listeners;
        Object metric;
        synchronized (lock) {
            if (type == MetricType.TIMER) {
                long[] existing = timerBounds.putIfAbsent(id.name(), bounds);
                if (existing != null && !Arrays.equals(existing, bounds))
                    throw new IllegalArgumentException("Conflicting timer boundaries");
            }
            metric = metrics.get(id);
            if (metric != null) return metric;
            metric = switch (type) {
                case COUNTER -> new EventCounter();
                case GAUGE -> new CurrentGauge();
                case TIMER -> new Histogram(bounds);
            };
            metrics.put(id, metric);
            listeners = List.copyOf(subscriptions);
        }
        for (var subscription : listeners) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) { }
        }
        return metric;
    }

    private final class Subscription implements Registration {
        final RegistrationListener listener;
        Subscription(RegistrationListener listener) { this.listener = listener; }
        public void close() {
            synchronized (lock) { subscriptions.remove(this); }
        }
    }

    public Registration onRegistration(RegistrationListener listener) {
        var subscription = new Subscription(Objects.requireNonNull(listener));
        synchronized (lock) { subscriptions.add(subscription); }
        return subscription;
    }

    public String scrape() {
        Map<MetricId, Object> copy;
        synchronized (lock) { copy = new HashMap<>(metrics); }
        var entries = new ArrayList<>(copy.entrySet());
        entries.sort(Comparator.comparing(entry -> entry.getKey().name()));
        var out = new StringBuilder();
        String previous = "";
        for (var entry : entries) {
            var id = entry.getKey();
            String name = id.name();
            Object metric = entry.getValue();
            if (!name.equals(previous)) {
                String type = metric instanceof Counter ? "counter" : metric instanceof Gauge ? "gauge" : "histogram";
                out.append("# TYPE ").append(name).append(' ').append(type).append('\n');
                previous = name;
            }
            var labels = new StringJoiner(",");
            id.tags().forEach((key, value) -> labels.add(key + "=\"" +
                    value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\""));
            String tags = id.tags().isEmpty() ? "" : "{" + labels + "}";
            if (metric instanceof Histogram timer) {
                var snapshot = timer.snapshot();
                String bucketPrefix = id.tags().isEmpty() ? "{" : "{" + labels + ",";
                for (int i = 0; i <= timer.bounds.length; i++) {
                    String bound = i == timer.bounds.length ? "+Inf"
                            : BigDecimal.valueOf(timer.bounds[i], 9).stripTrailingZeros().toPlainString();
                    out.append(name).append("_bucket").append(bucketPrefix).append("le=\"").append(bound).append("\"} ")
                            .append(snapshot.cumulativeBuckets().get(i)).append('\n');
                }
                out.append(name).append("_count").append(tags).append(' ').append(snapshot.count()).append('\n');
                String sum = BigDecimal.valueOf(snapshot.totalNanos(), 9).stripTrailingZeros().toPlainString();
                out.append(name).append("_sum").append(tags).append(' ').append(sum).append('\n');
            } else {
                long value = metric instanceof Counter counter ? counter.count() : ((Gauge) metric).get();
                out.append(name).append(tags).append(' ').append(value).append('\n');
            }
        }
        return out.toString();
    }
}
