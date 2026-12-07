package io.github.xandoid.javapeppers.aleppo.reader;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.poi.hssf.usermodel.HSSFRow;
import org.apache.poi.hssf.usermodel.HSSFSheet;
import org.apache.poi.hssf.usermodel.HSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * ExcelEventReader streams rows from an .xls worksheet. A background
 * ExcelReaderEventModel thread parses the file and hands each row to the
 * reader through a listener, then waits for read() to take it.
 * <p>
 * The reader has hung in the past (a missing workbook, and a race in the
 * hand-over), so every test runs with a timeout on a separate thread: a hang
 * fails the test instead of stalling the build.
 */
@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ExcelEventReaderTest {

    @TempDir
    Path dir;

    private static final Object[][] PEOPLE = {
            {"name", "age", "city"},
            {"alice", 30, "Boston"},
            {"bob", 41, "Denver"},
    };

    /** Writes an .xls with one sheet per array; null cells are left empty. */
    private Path workbook(String name, Object[][]... sheets) throws IOException {
        Path path = dir.resolve(name);
        try (HSSFWorkbook wb = new HSSFWorkbook()) {
            int n = 0;
            for (Object[][] rows : sheets) {
                HSSFSheet sheet = wb.createSheet("sheet" + (++n));
                for (int r = 0; r < rows.length; r++) {
                    HSSFRow row = sheet.createRow(r);
                    for (int c = 0; c < rows[r].length; c++) {
                        Object v = rows[r][c];
                        if (v instanceof Number num) {
                            row.createCell(c).setCellValue(num.doubleValue());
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

    /** Properties for sheet 1 of the workbook, plus any extra key/value pairs. */
    private static Properties props(Path workbook, String... extra) {
        Properties p = new Properties();
        p.setProperty("workbook", workbook.toString());
        p.setProperty("worksheet_number", "1");
        for (int i = 0; i < extra.length; i += 2) {
            p.setProperty(extra[i], extra[i + 1]);
        }
        return p;
    }

    private static ExcelEventReader open(Properties props, TreeMap<String, Object> params) {
        ExcelEventReader reader = new ExcelEventReader();
        reader.setProperties(props);
        reader.initialize(params);
        return reader;
    }

    private static ExcelEventReader open(Properties props) {
        return open(props, new TreeMap<>());
    }

    /** Reads until read() returns null; each row as field name -> value, in order. */
    private static List<Map<String, Object>> readAll(ExcelEventReader reader) {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Object o = reader.read(); o != null; o = reader.read()) {
            RecordCapsule rec = (RecordCapsule) o;
            Map<String, Object> row = new LinkedHashMap<>();
            for (int i = 0; i < rec.getFieldCount(); i++) {
                row.put(rec.getField(i).getName(), rec.getField(i).getData());
            }
            rows.add(row);
        }
        return rows;
    }

    @Test
    void colListReadsTheNamedColumnsOfEveryRow() throws IOException {
        ExcelEventReader reader = open(props(workbook("people.xls", PEOPLE), "col.list", "0:NAME|2:CITY"));

        // There's no header handling (col.header.exists is read but unused),
        // so the header row comes through as data.
        assertEquals(List.of(
                Map.of("NAME", "name", "CITY", "city"),
                Map.of("NAME", "alice", "CITY", "Boston"),
                Map.of("NAME", "bob", "CITY", "Denver")), readAll(reader));
    }

    @Test
    void columnsComeBackInColListOrder() throws IOException {
        ExcelEventReader reader = open(props(workbook("people.xls", PEOPLE), "col.list", "2:CITY|0:NAME"));

        assertEquals(List.of("CITY", "NAME"), List.copyOf(readAll(reader).get(1).keySet()));
    }

    @Test
    void numbersComeBackAsDecimalStrings() throws IOException {
        ExcelEventReader reader = open(props(workbook("people.xls", PEOPLE), "col.list", "1:AGE"));

        assertEquals(List.of("age", "30.0", "41.0"),
                readAll(reader).stream().map(r -> r.get("AGE")).toList());
    }

    @Test
    void rowOffsetSkipsLeadingRows() throws IOException {
        ExcelEventReader reader = open(props(workbook("people.xls", PEOPLE),
                "col.list", "0:NAME", "row.offset", "1"));

        assertEquals(List.of("alice", "bob"), readAll(reader).stream().map(r -> r.get("NAME")).toList());
    }

    @Test
    void worksheetNumberIsOneBased() throws IOException {
        Path wb = workbook("two.xls", PEOPLE, new Object[][]{{"x", "y"}, {"p", "q"}});
        ExcelEventReader reader = open(props(wb, "worksheet_number", "2", "col.list", "0:A|1:B"));

        assertEquals(List.of(Map.of("A", "x", "B", "y"), Map.of("A", "p", "B", "q")), readAll(reader));
    }

    @Test
    void anEmptyMiddleCellReadsAsAnEmptyString() throws IOException {
        Path wb = workbook("gap.xls", new Object[][]{{"a", "b", "c"}, {"d", null, "f"}});
        ExcelEventReader reader = open(props(wb, "col.list", "0:A|1:B|2:C"));

        assertEquals(Map.of("A", "d", "B", "", "C", "f"), readAll(reader).get(1));
    }

    @Test
    void readKeepsReturningNullAfterTheLastRow() throws IOException {
        ExcelEventReader reader = open(props(workbook("people.xls", PEOPLE), "col.list", "0:NAME"));

        readAll(reader);

        assertNull(reader.read());
        assertNull(reader.read());
    }

    @Test
    void pfxSelectsPrefixedProperties() throws IOException {
        Properties p = new Properties();
        p.setProperty("people.workbook", workbook("people.xls", PEOPLE).toString());
        p.setProperty("people.worksheet_number", "1");
        p.setProperty("people.col.list", "0:NAME");
        TreeMap<String, Object> params = new TreeMap<>();
        params.put("pfx", "people.");

        assertEquals(3, readAll(open(p, params)).size());
    }

    @Test
    void aRowWithAnEmptyLastCellIsNotDropped() throws IOException {
        Path wb = workbook("gap.xls", new Object[][]{{"a", "b", "c"}, {"g", "h", null}, {"i", "j", "k"}});
        ExcelEventReader reader = open(props(wb, "col.list", "0:A|1:B|2:C"));

        assertEquals(List.of(
                Map.of("A", "a", "B", "b", "C", "c"),
                Map.of("A", "g", "B", "h", "C", ""),
                Map.of("A", "i", "B", "j", "C", "k")), readAll(reader));
    }

    @Test
    void withoutColListEveryCellOfAFullRowIsRead() throws IOException {
        ExcelEventReader reader = open(props(workbook("people.xls", PEOPLE)));

        List<Map<String, Object>> rows = readAll(reader);

        assertEquals(3, rows.size());
        assertEquals(List.of("alice", "30.0", "Boston"), List.copyOf(rows.get(1).values()));
    }

    @Test
    void aMissingWorkbookEndsTheReadInsteadOfHanging() {
        ExcelEventReader reader = open(props(dir.resolve("missing.xls"), "col.list", "0:A"));

        assertNull(reader.read());
    }

    @Test
    void aLastRowWithAnEmptyLastCellIsStillRead() throws IOException {
        Path wb = workbook("tail.xls", new Object[][]{{"a", "b", "c"}, {"d", "e", null}});
        ExcelEventReader reader = open(props(wb, "col.list", "0:A|1:B|2:C"));

        assertEquals(List.of(
                Map.of("A", "a", "B", "b", "C", "c"),
                Map.of("A", "d", "B", "e", "C", "")), readAll(reader));
    }

    @Test
    void readingTheFirstSheetStopsAtItsEnd() throws IOException {
        Path wb = workbook("two.xls", PEOPLE, new Object[][]{{"x", "y", "z"}});
        ExcelEventReader reader = open(props(wb, "col.list", "0:NAME"));

        assertEquals(List.of("name", "alice", "bob"), readAll(reader).stream().map(r -> r.get("NAME")).toList());
    }

    @Test
    void readsEveryRowOfALargerSheet() throws IOException {
        // Excel stores rows in blocks of 32, so this crosses several blocks.
        Object[][] rows = new Object[100][];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = new Object[]{"r" + i, i};
        }
        ExcelEventReader reader = open(props(workbook("big.xls", rows), "col.list", "0:ID|1:N"));

        List<Map<String, Object>> got = readAll(reader);
        assertEquals(100, got.size());
        assertEquals(Map.of("ID", "r99", "N", "99.0"), got.get(99));
    }

    @Test
    void withoutColListEmptyCellsReadAsEmptyStringsAcrossTheSheetWidth() throws IOException {
        ExcelEventReader reader = open(props(workbook("people.xls", PEOPLE), "col.maxCol", "4"));

        List<Map<String, Object>> rows = readAll(reader);

        assertEquals(3, rows.size());
        assertEquals(List.of("bob", "41.0", "Denver", ""), List.copyOf(rows.get(2).values()));
    }
}
