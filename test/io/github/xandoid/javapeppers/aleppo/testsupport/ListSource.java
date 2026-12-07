package io.github.xandoid.javapeppers.aleppo.testsupport;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.source.AbstractRecordSource;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * An in-memory record source. Optionally gated: getNextRecord() blocks until
 * the gate is opened, so a test can control when a connector thread finishes.
 */
public class ListSource implements AbstractRecordSource {

    private final Deque<RecordCapsule> remaining;
    private final CountDownLatch gate;
    private RecordCapsule current;
    private volatile boolean closed;

    public ListSource(List<RecordCapsule> records) {
        this(records, null);
    }

    public ListSource(List<RecordCapsule> records, CountDownLatch gate) {
        this.remaining = new ArrayDeque<>(records);
        this.gate = gate;
    }

    public static ListSource of(RecordCapsule... records) {
        return new ListSource(List.of(records));
    }

    @Override
    public synchronized RecordCapsule getNextRecord() {
        if (gate != null) {
            try {
                if (!gate.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("ListSource gate was never opened");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
        current = remaining.pollFirst();
        return current;
    }

    @Override
    public synchronized RecordCapsule getCurrentRecord() {
        return current;
    }

    @Override
    public boolean closeSource() {
        closed = true;
        return true;
    }

    public boolean isClosed() {
        return closed;
    }

    @Override
    public int getRecordKey() {
        return 0;
    }

    @Override
    public RecordCapsule getHeaderRecord() {
        return null;
    }

    @Override
    public boolean reset() {
        return false;
    }

    @Override
    public void setProperties(Properties props) {
    }
}
