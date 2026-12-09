package io.github.xandoid.javapeppers.aleppo.common;

import java.util.Objects;

/**
 * Simple container to hold the position and SQL type for a key in
 * a record structure. Keys are used for any record, not only database rows.
 * <p>
 * The type is a {@link java.sql.Types} code. The library uses those codes as
 * its general type system for fields from any source (text files, JSON,
 * generated data and databases alike), so this doesn't tie a key to JDBC. A
 * driver's own codes, outside java.sql.Types, are allowed.
 * <p>
 * The name is optional: a key made with only a position and type has none.
 * A blank name is stored as null. Two keys are equal when their names,
 * positions and types are equal. The fields can be changed, so don't change
 * a key while it is in a hash-based set or map.
 *
 * @author gfa
 */
public class KeySpecification {

    public KeySpecification(int pos, int type) {
        this.field_position = pos;
        this.field_type = type;
    }

    public KeySpecification(String name, int pos, int type) {
        this.name = clean(name);
        this.field_position = pos;
        this.field_type = type;
    }

    public int getField_position() {
        return field_position;
    }

    public void setField_position(int field_position) {
        this.field_position = field_position;
    }

    public int getField_type() {
        return field_type;
    }

    public void setField_type(int field_type) {
        this.field_type = field_type;
    }

    protected String name = null;

    public String getName() {
        return name;
    }

    /** Sets the key's name; null is allowed, blank strings will be
     * converted to null.
     */
    public void setName(String name) {
        this.name = clean(name);
    }

    private static String clean(String name) {
        return name == null || name.isBlank() ? null : name;
    }

    @Override
    public boolean equals(Object o) {
        return this == o || (o instanceof KeySpecification k
                && field_position == k.field_position
                && field_type == k.field_type
                && Objects.equals(name, k.name));
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, field_position, field_type);
    }

    @Override
    public String toString() {
        return "KeySpecification[name=" + name + ", position=" + field_position + ", type=" + field_type + "]";
    }

    protected int field_position = 0;
    protected int field_type = java.sql.Types.NULL;
}
