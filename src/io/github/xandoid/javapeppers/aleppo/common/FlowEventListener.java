package io.github.xandoid.javapeppers.aleppo.common;

/**
 * Receives events published by a FlowNode, such as the statistics a monitor
 * reports. These are the "observers" listed in a dataflow configuration's
 * observers element; see io.github.xandoid.javapeppers.aleppo.observer.
 */
@FunctionalInterface
public interface FlowEventListener {

    /**
     * @param source the node that published the event
     * @param event  the event; built-in nodes publish Strings (for example
     *               FlowCountMonitor's JSON), but custom nodes may publish
     *               other objects
     */
    void flowEvent(FlowNode source, Object event);
}
