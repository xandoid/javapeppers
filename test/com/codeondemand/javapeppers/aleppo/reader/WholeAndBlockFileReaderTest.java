package com.codeondemand.javapeppers.aleppo.reader;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.readAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WholeFileReader returns a whole file in one read; BlockFileReader does the
 * same for text, and returns binary files in 10,000-byte blocks.
 */
class WholeAndBlockFileReaderTest {

    @TempDir
    Path dir;

    private Path binaryFile(int size) throws IOException {
        byte[] data = new byte[size];
        new Random(42).nextBytes(data);
        return Files.write(dir.resolve("data.bin"), data);
    }

    // ---- WholeFileReader ----------------------------------------------------

    @Test
    void wholeFileReaderReturnsTheFileInOneReadWithLinesTrimmed() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "  a  \n\nb\n");
        WholeFileReader reader = new WholeFileReader();
        reader.initialize(params("file", file.toString()));

        assertEquals(List.of("a\n\nb\n"), readAll(reader));
    }

    @Test
    void wholeFileReaderCanKeepWhitespace() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "  a  \n");
        WholeFileReader reader = new WholeFileReader();
        reader.initialize(params("file", file.toString(), "doTrim", "false"));

        assertEquals(List.of("  a  \n"), readAll(reader));
    }

    @Test
    void wholeFileReaderReturnsABinaryFileAsBytes() throws IOException {
        Path file = binaryFile(1000);
        WholeFileReader reader = new WholeFileReader();
        reader.initialize(params("file", file.toString(), "isBinary", "true"));

        assertArrayEquals(Files.readAllBytes(file), (byte[]) reader.read());
    }

    @Disabled("Bug: in binary mode WholeFileReader never signals the end. After returning "
            + "the file it keeps returning a zero-filled buffer of the same size, so a "
            + "dataflow reading it never finishes.")
    @Test
    void wholeFileReaderEndsAfterABinaryFile() throws IOException {
        WholeFileReader reader = new WholeFileReader();
        reader.initialize(params("file", binaryFile(1000).toString(), "isBinary", "true"));

        reader.read();

        assertNull(reader.read());
    }

    // ---- BlockFileReader ----------------------------------------------------

    @Test
    void blockFileReaderReturnsTextLikeWholeFileReader() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "  a  \nb\n");
        BlockFileReader reader = new BlockFileReader();
        reader.initialize(params("file", file.toString()));

        assertEquals(List.of("a\nb\n"), readAll(reader));
    }

    @Test
    void blockFileReaderReturnsABinaryFileInBlocks() throws IOException {
        Path file = binaryFile(25_000);
        BlockFileReader reader = new BlockFileReader();
        reader.initialize(params("file", file.toString(), "isBinary", "true"));

        List<Object> blocks = readAll(reader);

        assertEquals(List.of(10_000, 10_000, 5_000), blocks.stream().map(b -> ((byte[]) b).length).toList());
        ByteArrayOutputStream joined = new ByteArrayOutputStream();
        blocks.forEach(b -> joined.writeBytes((byte[]) b));
        assertArrayEquals(Files.readAllBytes(file), joined.toByteArray());
    }

    @Test
    void blockFileReaderCanHexEncodeBlocks() throws IOException {
        Path file = Files.write(dir.resolve("data.bin"), new byte[]{0x01, (byte) 0xAB, 0x7F});
        BlockFileReader reader = new BlockFileReader();
        reader.initialize(params("file", file.toString(), "isBinary", "true", "encode", "true"));

        assertEquals("01ab7f", new String((byte[]) reader.read(), StandardCharsets.US_ASCII));
        assertNull(reader.read());
    }

    @Test
    void blockFileReaderCanHexDecodeBlocks() throws IOException {
        Path file = Files.writeString(dir.resolve("data.hex"), "01ab7f");
        BlockFileReader reader = new BlockFileReader();
        reader.initialize(params("file", file.toString(), "isBinary", "true", "decode", "true"));

        assertEquals(HexFormat.of().formatHex(new byte[]{0x01, (byte) 0xAB, 0x7F}),
                HexFormat.of().formatHex((byte[]) reader.read()));
    }

    @Disabled("Bug: in binary mode, initialize() returns false even when the file opened "
            + "fine, and close() logs an error, returns false and leaves the stream open. "
            + "Affects both WholeFileReader and BlockFileReader.")
    @Test
    void binaryModeReportsSuccessAndClosesItsStream() throws IOException {
        Path file = binaryFile(100);
        WholeFileReader whole = new WholeFileReader();
        BlockFileReader block = new BlockFileReader();

        assertTrue(whole.initialize(params("file", file.toString(), "isBinary", "true")));
        assertTrue(block.initialize(params("file", file.toString(), "isBinary", "true")));
        assertTrue(whole.close());
        assertTrue(block.close());
    }
}
