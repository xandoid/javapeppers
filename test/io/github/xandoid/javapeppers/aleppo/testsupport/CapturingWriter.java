package io.github.xandoid.javapeppers.aleppo.testsupport;

import io.github.xandoid.javapeppers.aleppo.builder.NullBuilder;
import io.github.xandoid.javapeppers.aleppo.builder.RecordBuilder;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.destination.RecordDestination;
import io.github.xandoid.javapeppers.aleppo.writer.DestinationWriter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** A thread-safe DestinationWriter that keeps everything written to it. */
public class CapturingWriter extends DestinationWriter {

    private final List<Object> written = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger closeCount = new AtomicInteger();

    /** A RecordDestination with a NullBuilder, so the writer receives the RecordCapsules themselves. */
    public static Wired destination() {
        return destination(new NullBuilder());
    }

    public static Wired destination(RecordBuilder builder) {
        CapturingWriter writer = new CapturingWriter();
        RecordDestination dest = new RecordDestination();
        dest.initialize(writer, builder);
        return new Wired(dest, writer);
    }

    public record Wired(RecordDestination destination, CapturingWriter writer) {
    }

    @Override
    public boolean write(Object data) {
        written.add(data);
        return true;
    }

    public List<Object> written() {
        synchronized (written) {
            return List.copyOf(written);
        }
    }

    /** The written objects that are RecordCapsules (skips headers built as strings). */
    public List<RecordCapsule> records() {
        return written().stream()
                .filter(RecordCapsule.class::isInstance)
                .map(RecordCapsule.class::cast)
                .toList();
    }

    public int closeCount() {
        return closeCount.get();
    }

    @Override
    public boolean close() {
        closeCount.incrementAndGet();
        return true;
    }

    @Override
    public boolean reset() {
        return true;
    }

    @Override
    public void activate() {
    }
}
