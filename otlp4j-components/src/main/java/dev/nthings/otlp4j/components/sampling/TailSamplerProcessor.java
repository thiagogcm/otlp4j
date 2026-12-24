package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Holds spans until their trace is due, decides, and delivers what is kept.
///
/// Spans are acknowledged once they are held, so the outcome of their delivery cannot reach their sender. What the next
/// component refuses for now is delivered later, and what it rejects for good is part of the next flush report or fails
/// the shutdown.
///
/// Traces are decided and delivered by one thread at a time: usually by the timer, and when the memory is full by the
/// request that needs room.
final class TailSamplerProcessor implements Processor<TracesData> {

    private static final Logger log = LoggerFactory.getLogger(TailSamplerProcessor.class);

    private static final Duration TICK = Duration.ofMillis(200);

    /// What a sender that is refused is asked to wait.
    private static final Duration RETRY_AFTER = Duration.ofSeconds(1);

    private final ComponentId id;
    private final Downstream<TracesData> next;
    private final Clock clock;
    private final long earlyBytes;
    private final RuleBook rules;
    private final HeldMemory memory;
    private final SamplerMetrics metrics;
    private final Outbox outbox;
    private final TraceBuffer traces;
    private final ScheduledExecutorService timer;
    private final ReentrantLock deciding = new ReentrantLock();

    TailSamplerProcessor(ComponentContext ctx, TailSampler settings, Downstream<TracesData> next) {
        this.id = ctx.id();
        this.next = next;
        this.clock = ctx.clock();
        this.earlyBytes = Math.ceilDiv(settings.capacityBytes(), 10);
        this.rules = new RuleBook(ctx, settings);
        this.memory = new HeldMemory(settings.capacityBytes());
        this.metrics = new SamplerMetrics(ctx, memory);
        this.outbox = new Outbox(ctx.id(), next, memory);
        this.traces = new TraceBuffer(settings, metrics, memory, outbox);
        this.timer = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().name("tail-sampler-" + ctx.id()).factory());
    }

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<TracesData> payload) throws InterruptedException {
        var arrival = Arrival.of(context, payload.data());
        if (arrival.fragments().isEmpty()) {
            return DeliveryResult.accepted();
        }
        if (!memory.reserve(arrival) && !makeRoom(arrival)) {
            metrics.refused(arrival.spanCount());
            return DeliveryResult.throttled(RETRY_AFTER, "tail sampler is full, and the next component takes nothing");
        }
        if (!traces.add(arrival, clock.instant())) {
            arrival.fragments().forEach(memory::release);
            return DeliveryResult.shuttingDown("tail sampler is shutting down");
        }
        return DeliveryResult.accepted();
    }

    /// Decides the oldest traces before their time and delivers them, until there is room for a request.
    ///
    /// @return false when there is none, because no trace waits and the next component takes nothing
    private boolean makeRoom(Arrival arrival) throws InterruptedException {
        deciding.lockInterruptibly();
        try {
            while (!memory.reserve(arrival)) {
                // Some more than needed, for the next requests to find room and for batches worth sending.
                var decided = decideOldest(Math.max(memory.missing(arrival), earlyBytes));
                var delivered = outbox.deliver(Deadline.never());
                if (!decided && !delivered) {
                    return false;
                }
            }
            return true;
        } finally {
            deciding.unlock();
        }
    }

    private boolean decideOldest(long bytes) {
        long decided = 0;
        while (decided < bytes) {
            var oldest = traces.oldest();
            if (oldest == null) {
                break;
            }
            decide(oldest);
            metrics.decidedEarly();
            decided += oldest.bytes();
        }
        return decided > 0;
    }

    private void decide(TraceBuffer.Candidate candidate) {
        traces.settle(candidate.trace(), rules.decide(Signal.TRACES.merge(candidate.parts())));
    }

    /// Spans are only held here, unless the memory is full.
    @Override
    public boolean answersAtOnce() {
        return next.answersAtOnce();
    }

    @Override
    public void start() {
        timer.scheduleWithFixedDelay(this::decideDue, TICK.toMillis(), TICK.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void decideDue() {
        deciding.lock();
        try {
            var now = clock.instant();
            for (var due = traces.due(now); due != null; due = traces.due(now)) {
                decide(due);
            }
            outbox.deliver(Deadline.never());
        } catch (Throwable failure) {
            // Escaping would end the timer without a trace.
            log.error("Tail sampler {} failed to decide or deliver traces", id, failure);
        } finally {
            deciding.unlock();
        }
    }

    /// Decides every trace that is held, complete or not, and delivers what is kept.
    @Override
    public FlushReport flush(TimeBudget budget) throws InterruptedException, TimeoutException {
        if (!deciding.tryLock(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
            throw new TimeoutException("an earlier delivery has not ended");
        }
        try {
            decideAll();
            if (!deliverAll(budget)) {
                throw new TimeoutException("the next component did not take the kept traces in time");
            }
            return outbox.losses().take();
        } finally {
            deciding.unlock();
        }
    }

    /// Refuses further spans, and decides and delivers the traces that are held. When an earlier delivery outlasts the
    /// budget, this one follows it and gets as much time as the shutdown had.
    @Override
    public void shutdown(TimeBudget budget) throws InterruptedException {
        var allowance = budget.remaining();
        if (!traces.close()) {
            return;
        }
        timer.shutdown();
        deciding.lock();
        try {
            decideAll();
            if (!deliverAll(TimeBudget.of(allowance))) {
                outbox.abandon();
            }
        } finally {
            deciding.unlock();
            metrics.close();
        }
        var lost = outbox.losses().take();
        if (!lost.isSuccess()) {
            throw new IllegalStateException("spans of kept traces were lost: " + lost, lost.firstFailure());
        }
    }

    private void decideAll() {
        // Traces that begin in the meantime are left to the timer.
        for (var left = traces.size(); left > 0; left--) {
            decide(traces.oldest());
        }
    }

    /// Delivers every kept span, and tries again what is refused for now. The first attempt is made at once, because an
    /// earlier refusal may ask for more time than there is.
    ///
    /// @return false when the budget does not allow another attempt
    private boolean deliverAll(TimeBudget budget) throws InterruptedException {
        outbox.retryNow();
        while (true) {
            outbox.deliver(Deadline.after(budget.remaining(), Clock.systemUTC()));
            if (outbox.isEmpty()) {
                return true;
            }
            var wait = outbox.nanosToNextAttempt();
            if (wait >= budget.remainingNanos()) {
                return false;
            }
            TimeUnit.NANOSECONDS.sleep(wait);
        }
    }
}
