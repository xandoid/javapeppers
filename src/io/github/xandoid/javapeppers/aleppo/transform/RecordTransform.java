package io.github.xandoid.javapeppers.aleppo.transform;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;

/**
 * The RecordTransform class is an abstract base class that can be extended to
 * transform records flowing through the system. The implementing class
 * performs application-specific transforms on the records. These might be
 * simple, such as correcting data errors in fields, or much more complicated,
 * such as translating words or applying XSLT.
 *
 * @author gfa
 */
public abstract class RecordTransform extends RecordProcessor {

    /**
     * Transforms one record.
     *
     * @param input An object representing the record to be transformed
     * @return The transformed record object.
     */
    public abstract RecordCapsule doTransform(RecordCapsule input);

    public RecordCapsule processRecord(RecordCapsule record) {
        return doTransform(record);
    }
}
