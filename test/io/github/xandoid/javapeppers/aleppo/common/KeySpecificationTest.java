package io.github.xandoid.javapeppers.aleppo.common;

import org.junit.jupiter.api.Test;

import java.sql.Types;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** KeySpecification's names and equality, and RecordCapsule.keyEquals(). */
class KeySpecificationTest {

    @Test
    void blankOrNullNameMeansNoName() {
        KeySpecification ks = new KeySpecification("ID", 0, Types.INTEGER);
        ks.setName("  ");
        assertNull(ks.getName());
        ks.setName("ID");
        assertEquals("ID", ks.getName());
        ks.setName(null);
        assertNull(ks.getName());
        assertNull(new KeySpecification("", 0, Types.INTEGER).getName());
    }

    @Test
    void blankNamedKeyIsNotFoundByBlankName() {
        RecordCapsule rc = new RecordCapsule("r", null);
        rc.addDataCapsule(new DataCapsule("ID", 1), true);
        rc.keys.get(0).setName(" ");
        assertFalse(rc.isKey(" "));
        assertFalse(rc.isKey(""));
    }

    @Test
    void equalWhenNamePositionAndTypeMatch() {
        KeySpecification a = new KeySpecification("ID", 2, Types.INTEGER);
        KeySpecification b = new KeySpecification("ID", 2, Types.INTEGER);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertEquals(new KeySpecification(2, Types.INTEGER), new KeySpecification(null, 2, Types.INTEGER));

        assertNotEquals(a, new KeySpecification("CODE", 2, Types.INTEGER));
        assertNotEquals(a, new KeySpecification("ID", 3, Types.INTEGER));
        assertNotEquals(a, new KeySpecification("ID", 2, Types.VARCHAR));
        assertNotEquals(a, new KeySpecification(2, Types.INTEGER));
        assertNotEquals(a, null);
    }

    @Test
    void keyEqualsComparesSpecificationsNotObjects() {
        RecordCapsule one = new RecordCapsule("one", null);
        one.addDataCapsule(new DataCapsule("ID", 1), true);
        one.addDataCapsule(new DataCapsule("NAME", "Ann"), false);
        RecordCapsule two = new RecordCapsule("two", null);
        two.addDataCapsule(new DataCapsule("ID", 7), true);
        two.addDataCapsule(new DataCapsule("NAME", "Bob"), false);

        // Same key layout, different values and separate KeySpecification objects.
        assertTrue(one.keyEquals(two.keys));
        // A copy's keys are new objects; they used to compare as unequal.
        assertTrue(one.keyEquals(((RecordCapsule) one.cloneDC()).keys));

        RecordCapsule other = new RecordCapsule("other", null);
        other.addDataCapsule(new DataCapsule("NAME", "Ann"), false);
        other.addDataCapsule(new DataCapsule("ID", 1), true);
        assertFalse(one.keyEquals(other.keys));
    }
}
