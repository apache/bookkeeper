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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.EOFException;
import java.io.IOException;
import org.junit.Test;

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

    @Test(timeout = 60000)
    public void testReadOp() throws Exception {
        ByteBuf buf = newBufferWithOneRecord();
        LogRecord.Reader reader = new LogRecord.Reader(new TestRecordStream(), buf, 1L);
        LogRecordWithDLSN record = reader.readOp();
        assertNotNull(record);
        assertEquals("record-0", new String(record.getPayload(), UTF_8));
        assertNull(reader.readOp());
        buf.release();
    }

    @Test(timeout = 60000)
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

    @Test(timeout = 60000)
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
