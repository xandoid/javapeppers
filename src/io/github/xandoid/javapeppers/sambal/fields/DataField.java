package io.github.xandoid.javapeppers.sambal.fields;

/**
 * A generated field: it has a name and produces a value each time it is
 * asked (getNextValue), remembering the current one.
 */
public abstract class DataField {


    public abstract String getName();

    public abstract boolean isNumeric();

    public abstract Object getNextValue();

    public Object getCurrentValue() {
        if (current_value == null) {
            current_value = getNextValue();
        }
        return current_value;
    }

    protected Object current_value = null;

}
