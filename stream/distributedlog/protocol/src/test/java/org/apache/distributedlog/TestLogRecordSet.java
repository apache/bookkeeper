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
import static org.apache.distributedlog.LogRecord.MAX_LOGRECORDSET_SIZE;
import static org.apache.distributedlog.LogRecord.MAX_LOGRECORD_SIZE;
import static org.apache.distributedlog.LogRecordSet.HEADER_LEN;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

import com.google.common.collect.Lists;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.CustomLog;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.distributedlog.LogRecordSet.Reader;
import org.apache.distributedlog.LogRecordSet.Writer;
import org.apache.distributedlog.exceptions.LogRecordTooLongException;
import org.apache.distributedlog.io.CompressionCodec.Type;
import org.junit.Test;

/**
 * Test Case for {@link LogRecordSet}.
 */
@CustomLog
public class TestLogRecordSet {

    @Test(timeout = 60000)
    public void testEmptyRecordSet() throws Exception {
        Writer writer = LogRecordSet.newWriter(1024, Type.NONE);
        assertEquals("zero user bytes", HEADER_LEN, writer.getNumBytes());
        assertEquals("zero records", 0, writer.getNumRecords());

        ByteBuf buffer = writer.getBuffer();
        assertEquals("zero user bytes", HEADER_LEN, buffer.readableBytes());

        LogRecordWithDLSN record = new LogRecordWithDLSN(
                new DLSN(1L, 0L, 0L),
                1L,
                buffer,
                1L);
        record.setRecordSet();
        Reader reader = LogRecordSet.of(record);
        assertNull("Empty record set should return null",
                reader.nextRecord());
        reader.release();
    }

    @Test(timeout = 60000)
    public void testWriteTooLongRecord() throws Exception {
        Writer writer = LogRecordSet.newWriter(1024, Type.NONE);
        assertEquals("zero user bytes", HEADER_LEN, writer.getNumBytes());
        assertEquals("zero records", 0, writer.getNumRecords());

        ByteBuffer dataBuf = ByteBuffer.allocate(MAX_LOGRECORD_SIZE + 1);
        try {
            writer.writeRecord(dataBuf, new CompletableFuture<DLSN>());
            fail("Should fail on writing large record");
        } catch (LogRecordTooLongException lrtle) {
            // expected
        }
        assertEquals("zero user bytes", HEADER_LEN, writer.getNumBytes());
        assertEquals("zero records", 0, writer.getNumRecords());
        ByteBuf buffer = writer.getBuffer();
        assertEquals("zero user bytes", HEADER_LEN, buffer.readableBytes());

        LogRecordWithDLSN record = new LogRecordWithDLSN(
                new DLSN(1L, 0L, 0L),
                1L,
                buffer,
                1L);
        record.setRecordSet();
        Reader reader = LogRecordSet.of(record);
        assertNull("Empty record set should return null",
                reader.nextRecord());
        reader.release();
    }

    @Test(timeout = 20000)
    public void testWriteRecordsNoneCompressed() throws Exception {
        testWriteRecords(Type.NONE);
    }

    @Test(timeout = 20000)
    public void testWriteRecordsLZ4Compressed() throws Exception {
        testWriteRecords(Type.LZ4);
    }

    void testWriteRecords(Type codec) throws Exception {
        Writer writer = LogRecordSet.newWriter(1024, codec);
        assertEquals("zero user bytes", HEADER_LEN, writer.getNumBytes());
        assertEquals("zero records", 0, writer.getNumRecords());

        List<CompletableFuture<DLSN>> writePromiseList = Lists.newArrayList();
        /// write first 5 records
        for (int i = 0; i < 5; i++) {
            ByteBuffer record = ByteBuffer.wrap(("record-" + i).getBytes(UTF_8));
            CompletableFuture<DLSN> writePromise = new CompletableFuture<>();
            writer.writeRecord(record, writePromise);
            writePromiseList.add(writePromise);
            assertEquals((i + 1) + " records", (i + 1), writer.getNumRecords());
        }
        ByteBuffer dataBuf = ByteBuffer.allocate(MAX_LOGRECORD_SIZE + 1);
        try {
            writer.writeRecord(dataBuf, new CompletableFuture<>());
            fail("Should fail on writing large record");
        } catch (LogRecordTooLongException lrtle) {
            // expected
        }
        assertEquals("5 records", 5, writer.getNumRecords());

        /// write another 5 records
        for (int i = 0; i < 5; i++) {
            ByteBuffer record = ByteBuffer.wrap(("record-" + (i + 5)).getBytes(UTF_8));
            CompletableFuture<DLSN> writePromise = new CompletableFuture<>();
            writer.writeRecord(record, writePromise);
            writePromiseList.add(writePromise);
            assertEquals((i + 6) + " records", (i + 6), writer.getNumRecords());
        }

        ByteBuf buffer = writer.getBuffer();
        assertEquals("10 records", 10, writer.getNumRecords());

        // Test transmit complete
        writer.completeTransmit(1L, 1L, 10L);
        List<DLSN> writeResults = FutureUtils.result(FutureUtils.collect(writePromiseList));
        for (int i = 0; i < 10; i++) {
            assertEquals(new DLSN(1L, 1L, 10L + i), writeResults.get(i));
        }

        LogRecordWithDLSN record = new LogRecordWithDLSN(
                new DLSN(1L, 1L, 10L),
                99L,
                buffer,
                999L);
        record.setPositionWithinLogSegment(888);
        record.setRecordSet();
        Reader reader = LogRecordSet.of(record);
        LogRecordWithDLSN readRecord = reader.nextRecord();
        int numReads = 0;
        while (null != readRecord) {
            assertEquals(new DLSN(1L, 1L, 10L + numReads), readRecord.getDlsn());
            assertEquals(99L, readRecord.getTransactionId());
            assertEquals(888 + numReads, readRecord.getPositionWithinLogSegment());
            assertEquals(999L, readRecord.getStartSequenceIdOfCurrentSegment());
            assertEquals(999L + 888 + numReads - 1, readRecord.getSequenceId());
            // read next
            ++numReads;
            readRecord = reader.nextRecord();
        }
        assertEquals(10, numReads);
        reader.release();
    }

    @Test(timeout = 60000)
    public void testTruncatedRecordSetHeaderFailsWithIOException() throws Exception {
        // A record set payload shorter than the 16-byte header: only the metadata
        // and numRecords fields are present, the two length fields are missing.
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeInt(LogRecordSet.VERSION); // metadata: version match, NONE codec
        buffer.writeInt(0); // numRecords

        LogRecordWithDLSN record = new LogRecordWithDLSN(
                new DLSN(1L, 0L, 0L),
                1L,
                buffer,
                1L);
        record.setRecordSet();
        try {
            LogRecordSet.of(record);
            fail("Should fail with IOException on a truncated record set header");
        } catch (IOException e) {
            // expected: a truncated record set must surface as an IOException
        }
        buffer.release();
    }

    @Test(timeout = 60000)
    public void testInvalidCompressedDataLengthFailsWithIOException() throws Exception {
        // larger than the bytes that follow the header, and negative
        for (int compressedDataLen : new int[] { 100, -1 }) {
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeInt(LogRecordSet.VERSION); // metadata: version match, NONE codec
            buffer.writeInt(1); // numRecords
            buffer.writeInt(4); // decompressedDataLen
            buffer.writeInt(compressedDataLen);
            buffer.writeInt(0); // only 4 bytes of data follow the header

            LogRecordWithDLSN record = new LogRecordWithDLSN(
                    new DLSN(1L, 0L, 0L),
                    1L,
                    buffer,
                    1L);
            record.setRecordSet();
            try {
                LogRecordSet.of(record);
                fail("Should fail with IOException on an invalid compressed data length " + compressedDataLen);
            } catch (IOException e) {
                // expected: an invalid compressed length must surface as an IOException
            }
            buffer.release();
        }
    }

    @Test(timeout = 60000)
    public void testInvalidNumRecordsFailsWithIOException() throws Exception {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeInt(LogRecordSet.VERSION); // metadata: version match, NONE codec
        buffer.writeInt(-1); // numRecords
        buffer.writeInt(4); // decompressedDataLen
        buffer.writeInt(4); // compressedDataLen
        buffer.writeInt(0);
        assertRecordSetFailsWithIOException(buffer, "a negative numRecords");
    }

    @Test(timeout = 60000)
    public void testInvalidDecompressedDataLengthFailsWithIOException() throws Exception {
        // negative, and larger than the largest record set a writer can produce
        for (int decompressedDataLen : new int[] { -1, MAX_LOGRECORDSET_SIZE + 1, Integer.MAX_VALUE }) {
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeInt(LogRecordSet.VERSION | Type.LZ4.code()); // metadata: LZ4 codec
            buffer.writeInt(1); // numRecords
            buffer.writeInt(decompressedDataLen);
            buffer.writeInt(4); // compressedDataLen
            buffer.writeInt(0);
            assertRecordSetFailsWithIOException(buffer, "a decompressedDataLen of " + decompressedDataLen);
        }
    }

    private static void assertRecordSetFailsWithIOException(ByteBuf buffer, String description) {
        LogRecordWithDLSN record = new LogRecordWithDLSN(
                new DLSN(1L, 0L, 0L),
                1L,
                buffer,
                1L);
        record.setRecordSet();
        try {
            LogRecordSet.of(record);
            fail("Should fail with IOException on " + description);
        } catch (IOException e) {
            // expected: an invalid record set header must surface as an IOException
        }
        buffer.release();
    }

}
