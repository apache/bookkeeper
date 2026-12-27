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
import static org.junit.jupiter.api.Assertions.fail;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import org.apache.distributedlog.io.CompressionCodec.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Test Case for {@link LogRecord.Reader}.
 */
public class TestLogRecordReader {

    // offset of the payload length of the first record: record flags + transaction id
    private static final int LENGTH_OFFSET = 2 * Long.BYTES;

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

    private static ByteBuf newBufferWithOneRecord() {
        ByteBuf buf = Unpooled.buffer();
        new LogRecord.Writer(buf).writeOp(new LogRecord(1L, "record-0".getBytes(UTF_8)));
        return buf;
    }

    // offset of the record set within the entry: record flags + transaction id + payload length
    private static final int RECORD_SET_OFFSET = LENGTH_OFFSET + Integer.BYTES;

    /**
     * Create an entry buffer (reference count 1) with one record set that holds one record.
     */
    private static ByteBuf newBufferWithOneRecordSet() throws Exception {
        LogRecordSet.Writer writer = LogRecordSet.newWriter(1024, Type.NONE);
        writer.writeRecord(ByteBuffer.wrap("record-0".getBytes(UTF_8)), new CompletableFuture<>());
        ByteBuf recordSetBuf = writer.getBuffer();
        LogRecord recordSet = new LogRecord(1L, recordSetBuf);
        recordSet.setRecordSet();
        ByteBuf buf = Unpooled.buffer();
        new LogRecord.Writer(buf).writeOp(recordSet);
        recordSetBuf.release();
        return buf;
    }

    @Test
    @Timeout(60)
    public void testReadOpOfRecordSetReleasesBufferReference() throws Exception {
        ByteBuf buf = newBufferWithOneRecordSet();
        LogRecord.Reader reader = new LogRecord.Reader(new TestRecordStream(), buf, 1L);
        LogRecordWithDLSN record = reader.readOp();
        assertNotNull(record);
        assertEquals("record-0", new String(record.getPayload(), UTF_8));
        assertNull(reader.readOp());
        // the record set reader holds no reference of the entry buffer once it is exhausted
        assertEquals(1, buf.refCnt());
        buf.release();
    }

    private void assertReadOpFailsWithoutLeakingReference(ByteBuf buf) throws Exception {
        LogRecord.Reader reader = new LogRecord.Reader(new TestRecordStream(), buf, 1L);
        try {
            reader.readOp();
            fail("Should fail with IOException when the record set is corrupt");
        } catch (IOException ioe) {
            assertFalse(ioe instanceof EOFException);
        }
        // the entry reader releases its own reference once: nothing else may be left on the buffer
        assertEquals(1, buf.refCnt());
        buf.release();
        assertEquals(0, buf.refCnt());
    }

    private void assertSkipToFailsWithoutLeakingReference(ByteBuf buf) throws Exception {
        LogRecord.Reader reader = new LogRecord.Reader(new TestRecordStream(), buf, 1L);
        try {
            reader.skipTo(100L, false);
            fail("Should fail with IOException when the record set is corrupt");
        } catch (IOException ioe) {
            assertFalse(ioe instanceof EOFException);
        }
        assertEquals(1, buf.refCnt());
        buf.release();
        assertEquals(0, buf.refCnt());
    }

    private static ByteBuf withCorruptedCompressedLength() throws Exception {
        ByteBuf buf = newBufferWithOneRecordSet();
        buf.setInt(RECORD_SET_OFFSET + LogRecordSet.COMPRESSED_SIZE_OFFSET, Integer.MAX_VALUE / 2);
        return buf;
    }

    private static ByteBuf withVersionMismatch() throws Exception {
        ByteBuf buf = newBufferWithOneRecordSet();
        buf.setInt(RECORD_SET_OFFSET + LogRecordSet.METADATA_OFFSET, 0);
        return buf;
    }

    private static ByteBuf withCorruptedRecordLength() throws Exception {
        ByteBuf buf = newBufferWithOneRecordSet();
        buf.setInt(RECORD_SET_OFFSET + LogRecordSet.HEADER_LEN, Integer.MAX_VALUE / 2);
        return buf;
    }

    @Test
    @Timeout(60)
    public void testReadOpWithCorruptedCompressedLengthReleasesBufferReference() throws Exception {
        assertReadOpFailsWithoutLeakingReference(withCorruptedCompressedLength());
    }

    @Test
    @Timeout(60)
    public void testReadOpWithVersionMismatchReleasesBufferReference() throws Exception {
        assertReadOpFailsWithoutLeakingReference(withVersionMismatch());
    }

    @Test
    @Timeout(60)
    public void testReadOpWithCorruptedRecordLengthReleasesBufferReference() throws Exception {
        assertReadOpFailsWithoutLeakingReference(withCorruptedRecordLength());
    }

    @Test
    @Timeout(60)
    public void testSkipToWithCorruptedCompressedLengthReleasesBufferReference() throws Exception {
        assertSkipToFailsWithoutLeakingReference(withCorruptedCompressedLength());
    }

    @Test
    @Timeout(60)
    public void testSkipToWithVersionMismatchReleasesBufferReference() throws Exception {
        assertSkipToFailsWithoutLeakingReference(withVersionMismatch());
    }

    @Test
    @Timeout(60)
    public void testSkipToWithCorruptedRecordLengthReleasesBufferReference() throws Exception {
        assertSkipToFailsWithoutLeakingReference(withCorruptedRecordLength());
    }

    @Test
    @Timeout(60)
    public void testReadOp() throws Exception {
        ByteBuf buf = newBufferWithOneRecord();
        LogRecord.Reader reader = new LogRecord.Reader(new TestRecordStream(), buf, 1L);
        LogRecordWithDLSN record = reader.readOp();
        assertNotNull(record);
        assertEquals("record-0", new String(record.getPayload(), UTF_8));
        assertNull(reader.readOp());
        buf.release();
    }

    @Test
    @Timeout(60)
    public void testReadOpWithLengthExceedingRemainingBytes() throws Exception {
        ByteBuf buf = newBufferWithOneRecord();
        buf.setInt(LENGTH_OFFSET, Integer.MAX_VALUE / 2);
        LogRecord.Reader reader = new LogRecord.Reader(new TestRecordStream(), buf, 1L);
        try {
            reader.readOp();
            fail("Should fail with IOException when the stored record length exceeds the remaining bytes");
        } catch (IOException ioe) {
            // a corrupted length is an error, not the end of the data
            assertFalse(ioe instanceof EOFException);
        }
        buf.release();
    }

    @Test
    @Timeout(60)
    public void testSkipToWithLengthExceedingRemainingBytes() throws Exception {
        ByteBuf buf = newBufferWithOneRecord();
        buf.setInt(LENGTH_OFFSET, Integer.MAX_VALUE / 2);
        LogRecord.Reader reader = new LogRecord.Reader(new TestRecordStream(), buf, 1L);
        try {
            reader.skipTo(100L, false);
            fail("Should fail with IOException when the stored record length exceeds the remaining bytes");
        } catch (IOException ioe) {
            assertFalse(ioe instanceof EOFException);
        }
        buf.release();
    }

}
