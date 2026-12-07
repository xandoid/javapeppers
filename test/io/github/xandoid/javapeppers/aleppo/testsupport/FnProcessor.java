package io.github.xandoid.javapeppers.aleppo.testsupport;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

/** A RecordProcessor backed by a function; counts calls to done(). */
public class FnProcessor extends RecordProcessor {

    private final UnaryOperator<RecordCapsule> fn;
    private final AtomicInteger doneCount = new AtomicInteger();

    public FnProcessor(UnaryOperator<RecordCapsule> fn) {
        this.fn = fn;
    }

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        return fn.apply(input);
    }

    @Override
    public void done() {
        doneCount.incrementAndGet();
    }

    public int doneCount() {
        return doneCount.get();
    }

    @Override
    public boolean doInitialization() {
        return true;
    }
}
