package io.github.xandoid.javapeppers.aleppo.builder;

import io.github.xandoid.javapeppers.aleppo.common.FlowNode;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

/**
 * The base class of builders: a builder turns each record into what its
 * destination's writer writes (a line of text, a JSON object, a row), and can
 * make a header from a record's field names.
 */
public abstract class RecordBuilder extends FlowNode {

    /**
     * Generic interface to format the data encapsulated by the RecordCapsule into an
     * object suitable for output by a DestinationWriter object.
     *
     * @param r The incoming RecordCapsule
     * @return An object suitable for output to a destination.
     */
    public abstract Object buildRecord(RecordCapsule r);

    /**
     * Generic interface to format the meta-data encapsulated by the RecordCapsule into an
     * object suitable for output by a DestinationWriter object.
     *
     * @param r The incoming RecordCapsule
     * @return An object suitable for storing to a destination.
     */
    public abstract Object buildHeader(RecordCapsule r);

}
