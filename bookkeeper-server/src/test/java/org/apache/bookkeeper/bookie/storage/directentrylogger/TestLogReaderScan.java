/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.bookkeeper.bookie.storage.directentrylogger;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.apache.bookkeeper.bookie.storage.EntryLogScanner;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Test for {@link LogReaderScan}.
 */
public class TestLogReaderScan {

    private static final int LOG_ID = 1234;

    @Test
    public void testScanIntactLog() throws Exception {
        LogReader reader = new InMemoryLogReader(LOG_ID, buildLogWithTwoEntries());
        RecordingScanner scanner = new RecordingScanner();

        LogReaderScan.scan(ByteBufAllocator.DEFAULT, reader, scanner);

        Assertions.assertEquals(2, scanner.entries.size());
        Assertions.assertEquals(1L, scanner.entries.get(0)[0]);
        Assertions.assertEquals(Header.LOGFILE_LEGACY_HEADER_SIZE, scanner.entries.get(0)[1]);
        Assertions.assertEquals(2L, scanner.entries.get(1)[0]);
        Assertions.assertEquals(Header.LOGFILE_LEGACY_HEADER_SIZE + Integer.BYTES + 5000,
                                scanner.entries.get(1)[1]);
    }

    /**
     * A negative entry size at an aligned offset cannot be padding: skipping to the next
     * alignment would be a no-op and the scan would loop on the same offset forever
     * (issue #5192). It must fail with an IOException instead.
     */
    @Test
    public void testNegativeEntrySizeAtAlignedOffsetThrows() {
        byte[] data = buildLogWithTwoEntries();
        // set the high bit of the first size field, so it reads as negative
        ByteBuffer.wrap(data).putInt(Header.LOGFILE_LEGACY_HEADER_SIZE, 0x80000000 | 5000);

        LogReader reader = new InMemoryLogReader(LOG_ID, data);
        RecordingScanner scanner = new RecordingScanner();

        IOException e = Assertions.assertThrows(IOException.class,
            () -> LogReaderScan.scan(ByteBufAllocator.DEFAULT, reader, scanner));

        // the scan skips 1024 -> 4096, where a payload byte (0xFF) is read as a
        // negative size on an aligned offset; the message must carry log id and offset
        Assertions.assertTrue(e.getMessage().contains("logId=" + LOG_ID), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("offset=4096"), e.getMessage());
        Assertions.assertTrue(scanner.entries.isEmpty(), "no entry should be processed");
    }

    /**
     * Padding at a non-aligned offset must still be skipped by jumping to the next
     * alignment boundary, and the scan must continue with the entries after it.
     */
    @Test
    public void testPaddingAtUnalignedOffsetIsSkipped() throws Exception {
        byte[] data = new byte[16 * 1024];
        ByteBuffer buf = ByteBuffer.wrap(data);
        buf.putInt(Header.LOGFILE_LEGACY_HEADER_SIZE, -1); // padding marker, not aligned
        writeEntry(buf, Buffer.ALIGNMENT, 3, 500);

        LogReader reader = new InMemoryLogReader(LOG_ID, data);
        RecordingScanner scanner = new RecordingScanner();

        LogReaderScan.scan(ByteBufAllocator.DEFAULT, reader, scanner);

        Assertions.assertEquals(1, scanner.entries.size());
        Assertions.assertEquals(3L, scanner.entries.get(0)[0]);
        Assertions.assertEquals(Buffer.ALIGNMENT, scanner.entries.get(0)[1]);
    }

    /**
     * 16 KiB image: 1024-byte legacy header followed by two 5000-byte entries whose
     * payload (after the ledger id) is filled with 0xFF.
     */
    private static byte[] buildLogWithTwoEntries() {
        byte[] data = new byte[16 * 1024];
        ByteBuffer buf = ByteBuffer.wrap(data);
        int firstOffset = Header.LOGFILE_LEGACY_HEADER_SIZE;
        int secondOffset = firstOffset + Integer.BYTES + 5000;
        writeEntry(buf, firstOffset, 1, 5000);
        writeEntry(buf, secondOffset, 2, 5000);
        return data;
    }

    private static void writeEntry(ByteBuffer buf, int offset, long ledgerId, int payloadSize) {
        buf.putInt(offset, payloadSize);
        buf.putLong(offset + Integer.BYTES, ledgerId);
        for (int i = offset + Integer.BYTES + Long.BYTES; i < offset + Integer.BYTES + payloadSize; i++) {
            buf.put(i, (byte) 0xFF);
        }
    }

    private static final class RecordingScanner implements EntryLogScanner {
        private final List<long[]> entries = new ArrayList<>();

        @Override
        public boolean accept(long ledgerId) {
            return true;
        }

        @Override
        public void process(long ledgerId, long offset, ByteBuf entry) {
            entries.add(new long[]{ledgerId, offset});
        }
    }

    private static final class InMemoryLogReader implements LogReader {
        private final int logId;
        private final byte[] data;

        InMemoryLogReader(int logId, byte[] data) {
            this.logId = logId;
            this.data = data;
        }

        @Override
        public int logId() {
            return logId;
        }

        @Override
        public long maxOffset() {
            return data.length;
        }

        @Override
        public ByteBuf readBufferAt(long offset, int size) {
            return Unpooled.wrappedBuffer(data, (int) offset, size);
        }

        @Override
        public void readIntoBufferAt(ByteBuf buffer, long offset, int size) {
            buffer.writeBytes(data, (int) offset, size);
        }

        @Override
        public int readIntAt(long offset) {
            return ByteBuffer.wrap(data, (int) offset, Integer.BYTES).getInt();
        }

        @Override
        public long readLongAt(long offset) {
            return ByteBuffer.wrap(data, (int) offset, Long.BYTES).getLong();
        }

        @Override
        public ByteBuf readEntryAt(int offset) {
            int size = readIntAt(offset - Integer.BYTES);
            return Unpooled.wrappedBuffer(data, offset, size);
        }

        @Override
        public void close() {
        }

        @Override
        public boolean isClosed() {
            return false;
        }
    }
}
