package io.github.xandoid.javapeppers.aleppo.common;

import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** DataCapsule.cloneDC() and RecordCapsule.cloneDC(). */
class CloneDCTest {

    @Test
    void dataCapsuleCopyHasSameNameDataAndMetadata() {
        DataCapsule dc = new DataCapsule("NAME", "Ann", "VARCHAR", 20);
        dc.setMetaData("display_name", "Name");

        DataCapsule copy = dc.cloneDC();

        assertNotSame(dc, copy);
        assertFalse(copy instanceof RecordCapsule);
        assertEquals("NAME", copy.getName());
        assertEquals("Ann", copy.getData());
        assertEquals("VARCHAR", copy.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY));
        assertEquals(20, copy.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY));
        assertEquals("Name", copy.getMetaData("display_name"));
    }

    @Test
    void dataCapsuleCopyHasItsOwnMetadataMap() {
        DataCapsule dc = new DataCapsule("NAME", "Ann");
        DataCapsule copy = dc.cloneDC();

        copy.setMetaData("display_name", "Name");
        copy.setData("Bob");

        assertNull(dc.getMetaData("display_name"));
        assertEquals("Ann", dc.getData());
    }

    @Test
    void nullDataCapsuleStaysNull() {
        DataCapsule copy = new DataCapsule("EMPTY", null).cloneDC();
        assertTrue(copy.isNull());
        assertNull(copy.getData());
    }

    @Test
    void recordCopyKeepsFieldsKeysAndRecordMetadata() {
        Properties props = new Properties();
        props.setProperty("mail.to", "ops@example.com");
        RecordCapsule rec = new RecordCapsule("record", "record");
        rec.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY, props);
        rec.addDataCapsule(new DataCapsule("ID", 42), true);
        rec.addDataCapsule(new DataCapsule("NAME", "Ann", "VARCHAR", 20), false);

        RecordCapsule copy = rec.cloneDC();

        assertEquals("record", copy.getName());
        assertEquals("record", copy.getData());
        assertSame(props, copy.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY));
        assertEquals(2, copy.getFieldCount());
        assertEquals(42, copy.getField("ID").getData());
        assertEquals("Ann", copy.getField("NAME").getData());
        assertEquals("VARCHAR", copy.getField("NAME").getMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY));
        assertTrue(copy.isKey("ID"));
        assertFalse(copy.isKey("NAME"));
        assertEquals("42", copy.getKeyString());
        assertTrue(copy.compareKeys(rec));
    }

    @Test
    void changingTheCopyLeavesTheOriginalAlone() {
        RecordCapsule rec = new RecordCapsule("record", "record");
        rec.addDataCapsule(new DataCapsule("ID", 42), true);
        rec.addDataCapsule(new DataCapsule("NAME", "Ann"), false);

        RecordCapsule copy = rec.cloneDC();
        copy.getField("NAME").setData("Bob");
        copy.addDataCapsule(new DataCapsule("CITY", "Oslo"), true);
        copy.removeField("ID");

        assertEquals(2, rec.getFieldCount());
        assertEquals("Ann", rec.getField("NAME").getData());
        assertNull(rec.getField("CITY"));
        assertTrue(rec.isKey("ID"));
        assertFalse(rec.isKey("CITY"));
        assertEquals("42", rec.getKeyString());
    }

    @Test
    void nestedRecordsAreCopiedWithTheirFields() {
        RecordCapsule address = new RecordCapsule("ADDRESS", "address");
        address.addDataCapsule(new DataCapsule("CITY", "Oslo"), false);
        RecordCapsule rec = new RecordCapsule("record", "record");
        rec.addDataCapsule(address, false);

        RecordCapsule copy = rec.cloneDC();

        RecordCapsule copiedAddress = assertInstanceOf(RecordCapsule.class, copy.getField("ADDRESS"));
        assertNotSame(address, copiedAddress);
        assertEquals("address", copiedAddress.getData());
        assertEquals("Oslo", copiedAddress.getField("CITY").getData());

        copiedAddress.getField("CITY").setData("Bergen");
        assertEquals("Oslo", address.getField("CITY").getData());
    }

    @Test
    void cloneThroughDataCapsuleReferenceIsStillARecordCopy() {
        RecordCapsule rec = new RecordCapsule("record", "record");
        rec.addDataCapsule(new DataCapsule("ID", 42), true);
        DataCapsule asCapsule = rec;

        RecordCapsule copy = assertInstanceOf(RecordCapsule.class, asCapsule.cloneDC());
        assertEquals(1, copy.getFieldCount());
        assertTrue(copy.isKey("ID"));
    }
}
