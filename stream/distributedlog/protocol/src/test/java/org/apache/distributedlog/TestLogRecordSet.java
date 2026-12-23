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
import static org.apache.distributedlog.LogRecord.MAX_LOGRECORD_SIZE;
import static org.apache.distributedlog.LogRecordSet.HEADER_LEN;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;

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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Test Case for {@link LogRecordSet}.
 */
@CustomLog
public class TestLogRecordSet {

    @Test
    @Timeout(60)
    public void testEmptyRecordSet() throws Exception {
        Writer writer = LogRecordSet.newWriter(1024, Type.NONE);
        assertEquals(HEADER_LEN, writer.getNumBytes(), "zero user bytes");
        assertEquals(0, writer.getNumRecords(), "zero records");

        ByteBuf buffer = writer.getBuffer();
        assertEquals(HEADER_LEN, buffer.readableBytes(), "zero user bytes");

        LogRecordWithDLSN record = new LogRecordWithDLSN(
                new DLSN(1L, 0L, 0L),
                1L,
                buffer,
                1L);
        record.setRecordSet();
        Reader reader = LogRecordSet.of(record);
        assertNull(reader.nextRecord(), "Empty record set should return null");
        reader.release();
    }

    @Test
    @Timeout(60)
    public void testWriteTooLongRecord() throws Exception {
        Writer writer = LogRecordSet.newWriter(1024, Type.NONE);
        assertEquals(HEADER_LEN, writer.getNumBytes(), "zero user bytes");
        assertEquals(0, writer.getNumRecords(), "zero records");

        ByteBuffer dataBuf = ByteBuffer.allocate(MAX_LOGRECORD_SIZE + 1);
        try {
            writer.writeRecord(dataBuf, new CompletableFuture<DLSN>());
            fail("Should fail on writing large record");
        } catch (LogRecordTooLongException lrtle) {
            // expected
        }
        assertEquals(HEADER_LEN, writer.getNumBytes(), "zero user bytes");
        assertEquals(0, writer.getNumRecords(), "zero records");
        ByteBuf buffer = writer.getBuffer();
        assertEquals(HEADER_LEN, buffer.readableBytes(), "zero user bytes");

        LogRecordWithDLSN record = new LogRecordWithDLSN(
                new DLSN(1L, 0L, 0L),
                1L,
                buffer,
                1L);
        record.setRecordSet();
        Reader reader = LogRecordSet.of(record);
        assertNull(reader.nextRecord(), "Empty record set should return null");
        reader.release();
    }

    @Test
    @Timeout(20)
    public void testWriteRecordsNoneCompressed() throws Exception {
        testWriteRecords(Type.NONE);
    }

    @Test
    @Timeout(20)
    public void testWriteRecordsLZ4Compressed() throws Exception {
        testWriteRecords(Type.LZ4);
    }

    void testWriteRecords(Type codec) throws Exception {
        Writer writer = LogRecordSet.newWriter(1024, codec);
        assertEquals(HEADER_LEN, writer.getNumBytes(), "zero user bytes");
        assertEquals(0, writer.getNumRecords(), "zero records");

        List<CompletableFuture<DLSN>> writePromiseList = Lists.newArrayList();
        /// write first 5 records
        for (int i = 0; i < 5; i++) {
            ByteBuffer record = ByteBuffer.wrap(("record-" + i).getBytes(UTF_8));
            CompletableFuture<DLSN> writePromise = new CompletableFuture<>();
            writer.writeRecord(record, writePromise);
            writePromiseList.add(writePromise);
            assertEquals((i + 1), writer.getNumRecords(), (i + 1) + " records");
        }
        ByteBuffer dataBuf = ByteBuffer.allocate(MAX_LOGRECORD_SIZE + 1);
        try {
            writer.writeRecord(dataBuf, new CompletableFuture<>());
            fail("Should fail on writing large record");
        } catch (LogRecordTooLongException lrtle) {
            // expected
        }
        assertEquals(5, writer.getNumRecords(), "5 records");

        /// write another 5 records
        for (int i = 0; i < 5; i++) {
            ByteBuffer record = ByteBuffer.wrap(("record-" + (i + 5)).getBytes(UTF_8));
            CompletableFuture<DLSN> writePromise = new CompletableFuture<>();
            writer.writeRecord(record, writePromise);
            writePromiseList.add(writePromise);
            assertEquals((i + 6), writer.getNumRecords(), (i + 6) + " records");
        }

        ByteBuf buffer = writer.getBuffer();
        assertEquals(10, writer.getNumRecords(), "10 records");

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
    public void testNextRecordWithCorruptedRecordLengthThrowsIOException() throws Exception {
        Writer writer = LogRecordSet.newWriter(1024, Type.NONE);
        writer.writeRecord(ByteBuffer.wrap("record-0".getBytes(UTF_8)), new CompletableFuture<>());
        ByteBuf buffer = writer.getBuffer();
        // corrupt the stored length of the first record so that it is larger than
        // the data actually stored in the record set
        buffer.setInt(HEADER_LEN, Integer.MAX_VALUE / 2);

        LogRecordWithDLSN record = new LogRecordWithDLSN(
                new DLSN(1L, 0L, 0L),
                1L,
                buffer,
                1L);
        record.setRecordSet();
        Reader reader = LogRecordSet.of(record);
        try {
            reader.nextRecord();
            fail("Should fail with IOException when the stored record length is corrupted");
        } catch (IOException ioe) {
            // expected: a corrupted record length must surface as an IOException
            // so that the entry readers can record the error and release the buffer,
            // not as an unchecked IndexOutOfBoundsException
        } finally {
            reader.release();
        }
    }

    @Test(timeout = 60000)
    public void testReaderWithCorruptedCompressedLengthThrowsIOException() throws Exception {
        Writer writer = LogRecordSet.newWriter(1024, Type.NONE);
        writer.writeRecord(ByteBuffer.wrap("record-0".getBytes(UTF_8)), new CompletableFuture<>());
        ByteBuf buffer = writer.getBuffer();
        // corrupt the stored compressed data length in the record set header
        buffer.setInt(LogRecordSet.COMPRESSED_SIZE_OFFSET, Integer.MAX_VALUE / 2);

        LogRecordWithDLSN record = new LogRecordWithDLSN(new DLSN(1L, 0L, 0L), 1L, buffer, 1L);
        record.setRecordSet();
        try {
            LogRecordSet.of(record);
            fail("Should fail with IOException when the stored compressed length is corrupted");
        } catch (IOException ioe) {
            // expected
        }
    }

    @Test(timeout = 60000)
    public void testReaderWithTruncatedHeaderThrowsIOException() throws Exception {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeInt(LogRecordSet.VERSION);
        buffer.writeInt(1);

        LogRecordWithDLSN record = new LogRecordWithDLSN(new DLSN(1L, 0L, 0L), 1L, buffer, 1L);
        record.setRecordSet();
        try {
            LogRecordSet.of(record);
            fail("Should fail with IOException when the record set header is truncated");
        } catch (IOException ioe) {
            // expected
        }
    }

    @Test(timeout = 60000)
    public void testNumRecordsWithTruncatedHeaderThrowsIOException() throws Exception {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeInt(LogRecordSet.VERSION);

        LogRecordWithDLSN record = new LogRecordWithDLSN(new DLSN(1L, 0L, 0L), 1L, buffer, 1L);
        record.setRecordSet();
        try {
            LogRecordSet.numRecords(record);
            fail("Should fail with IOException when the record set header is truncated");
        } catch (IOException ioe) {
            // expected
        }
    }

}
