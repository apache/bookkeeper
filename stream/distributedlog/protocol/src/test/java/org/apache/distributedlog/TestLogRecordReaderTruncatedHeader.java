/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.distributedlog;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.EOFException;
import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Test Case for {@link LogRecord.Reader} on an entry that ends in a truncated record header.
 */
public class TestLogRecordReaderTruncatedHeader {

    // record flags + transaction id + payload length
    private static final int RECORD_HEADER_LEN = 2 * Long.BYTES + Integer.BYTES;

    private static class TestRecordStream implements RecordStream {
        private long slotId = 0L;

        @Override
        public void advance(int numRecords) {
            slotId += numRecords;
        }

        @Override
        public DLSN getCurrentPosition() {
            return new DLSN(1L, 0L, slotId);
        }

        @Override
        public String getName() {
            return "test-record-stream";
        }
    }

    /**
     * Create an entry with one complete record, followed by the first {@code fragmentLen} bytes of a second one.
     */
    private static ByteBuf newEntryWithTruncatedHeader(int fragmentLen) {
        ByteBuf complete = Unpooled.buffer();
        LogRecord.Writer writer = new LogRecord.Writer(complete);
        writer.writeOp(new LogRecord(1L, "record-1".getBytes(UTF_8)));
        int completeLen = complete.readableBytes();
        writer.writeOp(new LogRecord(2L, "record-2".getBytes(UTF_8)));
        return complete.slice(0, completeLen + fragmentLen);
    }

    private static LogRecord.Reader newReader(ByteBuf entry) {
        return new LogRecord.Reader(new TestRecordStream(), entry, 1L);
    }

    @Test
    @Timeout(60)
    public void testReadOpWithTruncatedRecordHeader() throws Exception {
        // every fragment shorter than a record header, so that each of the reads of the header is covered:
        // flags (1-7 bytes), transaction id (8-15 bytes) and payload length (16-19 bytes)
        for (int fragmentLen = 1; fragmentLen < RECORD_HEADER_LEN; fragmentLen++) {
            LogRecord.Reader reader = newReader(newEntryWithTruncatedHeader(fragmentLen));
            LogRecordWithDLSN record = reader.readOp();
            assertNotNull(record);
            assertEquals("record-1", new String(record.getPayload(), UTF_8));
            try {
                reader.readOp();
                fail("readOp should fail with IOException on a header truncated to " + fragmentLen + " bytes");
            } catch (IOException ioe) {
                // EOFException is the expected end of the data for the readers, it must not be used here
                assertFalse(ioe instanceof EOFException);
            }
        }
    }

    @Test
    @Timeout(60)
    public void testSkipToWithTruncatedRecordHeader() throws Exception {
        for (int fragmentLen = 1; fragmentLen < RECORD_HEADER_LEN; fragmentLen++) {
            LogRecord.Reader reader = newReader(newEntryWithTruncatedHeader(fragmentLen));
            try {
                // the transaction id is beyond the complete record, skipTo reaches the truncated header
                reader.skipTo(100L, false);
                fail("skipTo should fail with IOException on a header truncated to " + fragmentLen + " bytes");
            } catch (IOException ioe) {
                assertFalse(ioe instanceof EOFException);
            }
        }
    }

    @Test
    @Timeout(60)
    public void testReadOpAtEndOfEntry() throws Exception {
        LogRecord.Reader reader = newReader(newEntryWithTruncatedHeader(0));
        assertNotNull(reader.readOp());
        assertNull(reader.readOp());
    }

    @Test
    @Timeout(60)
    public void testSkipToAtEndOfEntry() throws Exception {
        LogRecord.Reader reader = newReader(newEntryWithTruncatedHeader(0));
        // the end of the entry is reached without finding the transaction id
        assertFalse(reader.skipTo(100L, false));
    }

    @Test
    @Timeout(60)
    public void testSkipToCompleteRecord() throws Exception {
        // the complete second record is found, the skipped one before it is not affected by the header checks
        ByteBuf entry = Unpooled.buffer();
        LogRecord.Writer writer = new LogRecord.Writer(entry);
        writer.writeOp(new LogRecord(1L, "record-1".getBytes(UTF_8)));
        writer.writeOp(new LogRecord(2L, "record-2".getBytes(UTF_8)));
        LogRecord.Reader reader = newReader(entry);
        assertTrue(reader.skipTo(2L, false));
        LogRecordWithDLSN record = reader.readOp();
        assertNotNull(record);
        assertEquals(2L, record.getTransactionId());
    }
}
