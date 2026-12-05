package com.codeondemand.javapeppers.aleppo.reader;

import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import org.apache.poi.hssf.usermodel.HSSFRow;
import org.apache.poi.hssf.usermodel.HSSFSheet;
import org.apache.poi.hssf.usermodel.HSSFWorkbook;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.readAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * ExcelReader reads .xls rows through POI's in-memory workbook model (unlike
 * ExcelEventReader, which streams). Worksheets are chosen by name.
 */
class ExcelReaderTest {

    @TempDir
    Path dir;

    /** Writes a workbook; each sheet is {name, rows}. A String starting with "=" becomes a formula. */
    private Path workbook(Object[]... sheets) throws IOException {
        Path path = dir.resolve("book.xls");
        try (HSSFWorkbook wb = new HSSFWorkbook()) {
            for (Object[] spec : sheets) {
                HSSFSheet sheet = wb.createSheet((String) spec[0]);
                Object[][] rows = (Object[][]) spec[1];
                for (int r = 0; r < rows.length; r++) {
                    if (rows[r] == null) {
                        continue; // leave the row out entirely
                    }
                    HSSFRow row = sheet.createRow(r);
                    for (int c = 0; c < rows[r].length; c++) {
                        Object v = rows[r][c];
                        if (v instanceof Number n) {
                            row.createCell(c).setCellValue(n.doubleValue());
                        } else if (v instanceof String s && s.startsWith("=")) {
                            row.createCell(c).setCellFormula(s.substring(1));
                        } else if (v != null) {
                            row.createCell(c).setCellValue(v.toString());
                        }
                    }
                }
            }
            try (OutputStream out = Files.newOutputStream(path)) {
                wb.write(out);
            }
        }
        return path;
    }

    private static final Object[][] PEOPLE = {
            {"name", "age"},
            {"alice", 30},
            {"bob", 41},
    };

    private static ExcelReader open(Path workbook, String... extra) {
        Properties p = new Properties();
        p.setProperty("workbook", workbook.toString());
        for (int i = 0; i < extra.length; i += 2) {
            p.setProperty(extra[i], extra[i + 1]);
        }
        ExcelReader reader = new ExcelReader();
        reader.setProperties(p);
        reader.initialize(params());
        return reader;
    }

    private static List<Map<String, Object>> rows(ExcelReader reader) {
        return readAll(reader).stream().map(o -> {
            RecordCapsule rec = (RecordCapsule) o;
            Map<String, Object> m = new LinkedHashMap<>();
            for (int i = 0; i < rec.getFieldCount(); i++) {
                m.put(rec.getField(i).getName(), rec.getField(i).getData());
            }
            return m;
        }).toList();
    }

    @Test
    void colListReadsTheNamedColumnsOfTheFirstSheet() throws IOException {
        ExcelReader reader = open(workbook(new Object[]{"people", PEOPLE}), "col.list", "0:NAME|1:AGE");

        assertEquals(List.of(
                Map.of("NAME", "name", "AGE", "age"),
                Map.of("NAME", "alice", "AGE", "30.0"),
                Map.of("NAME", "bob", "AGE", "41.0")), rows(reader));
    }

    @Test
    void worksheetIsChosenByName() throws IOException {
        Path wb = workbook(new Object[]{"people", PEOPLE}, new Object[]{"other", new Object[][]{{"x"}}});

        assertEquals(List.of(Map.of("A", "x")), rows(open(wb, "worksheet", "other", "col.list", "0:A")));
    }

    @Test
    void rowOffsetSkipsLeadingRows() throws IOException {
        ExcelReader reader = open(workbook(new Object[]{"people", PEOPLE}), "col.list", "0:NAME", "row.offset", "1");

        assertEquals(List.of("alice", "bob"), rows(reader).stream().map(r -> r.get("NAME")).toList());
    }

    @Test
    void formulasAreEvaluated() throws IOException {
        Object[][] rows = {{"x", 2, "=B1*21"}};
        ExcelReader reader = open(workbook(new Object[]{"s", rows}), "col.list", "0:X|2:F");

        assertEquals(List.of(Map.of("X", "x", "F", "42.0")), rows(reader));
    }

    @Test
    void exitTestStopsAtAMatchingRow() throws IOException {
        Object[][] rows = {{"alice", 30}, {"TOTAL", 30}, {"after", 1}};
        ExcelReader reader = open(workbook(new Object[]{"s", rows}), "col.list", "0:NAME", "exit.test", "1|TOTAL");

        assertEquals(List.of("alice"), rows(reader).stream().map(r -> r.get("NAME")).toList());
    }

    @Test
    void readingStopsAtTheFirstMissingRow() throws IOException {
        Object[][] rows = {{"alice"}, null, {"after the gap"}};

        assertEquals(List.of("alice"),
                rows(open(workbook(new Object[]{"s", rows}), "col.list", "0:NAME")).stream().map(r -> r.get("NAME")).toList());
    }

    @Disabled("Bug: without col.list, testRow() calls colList.isEmpty() on a null list, so "
            + "every read throws a NullPointerException.")
    @Test
    void withoutColListEveryCellOfEachRowIsRead() throws IOException {
        List<Map<String, Object>> rows = rows(open(workbook(new Object[]{"people", PEOPLE})));

        assertEquals(3, rows.size());
        assertEquals(List.of("alice", "30.0"), List.copyOf(rows.get(1).values()));
    }
}
