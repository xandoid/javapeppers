package io.github.xandoid.javapeppers.aleppo.observer;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.FlowEventListener;
import io.github.xandoid.javapeppers.aleppo.common.FlowNode;

/**
 * Base class for the observers that a dataflow configuration attaches to its
 * processing nodes (in the observers element). Subclasses override
 * {@link #flowEvent(FlowNode, Object)} to act on the events nodes publish.
 */
public class NullObserver extends FlowNode implements FlowEventListener {

    /**
     * Marker kept for compatibility with older ConfigurationLoader versions,
     * which identified observers by this method.
     */
    public void isObservable() {
    }

    public void flowEvent(FlowNode source, Object event) {
        // this is a passive observer - lol
    }

    /** Takes no settings. */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
