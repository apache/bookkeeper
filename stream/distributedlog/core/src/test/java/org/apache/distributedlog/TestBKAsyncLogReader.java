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

import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.lang.reflect.Field;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.distributedlog.injector.AsyncFailureInjector;
import org.junit.Test;

/**
 * Test Case of {@link BKAsyncLogReader}.
 */
public class TestBKAsyncLogReader {

    @Test(timeout = 30000)
    public void testReadNextCompletesExceptionallyOnUncheckedDecodeException() throws Exception {
        DistributedLogConfiguration conf = new DistributedLogConfiguration();
        conf.setReaderIdleErrorThresholdMillis(Integer.MAX_VALUE);

        BKDistributedLogManager bkdlm = mock(BKDistributedLogManager.class);
        BKLogReadHandler readHandler = mock(BKLogReadHandler.class);
        OrderedScheduler scheduler = mock(OrderedScheduler.class);
        ReadAheadEntryReader readAheadReader = mock(ReadAheadEntryReader.class);

        when(bkdlm.getStreamName()).thenReturn("test-stream");
        when(bkdlm.getConf()).thenReturn(conf);
        when(bkdlm.createReadHandler(any(), any(), eq(true))).thenReturn(readHandler);
        when(bkdlm.getFailureInjector()).thenReturn(AsyncFailureInjector.NULL);
        when(readHandler.getFullyQualifiedName()).thenReturn("test-stream");

        BKAsyncLogReader reader = new BKAsyncLogReader(
                bkdlm,
                scheduler,
                DLSN.InitialDLSN,
                Optional.empty(),
                false,
                NullStatsLogger.INSTANCE);
        Field readAheadReaderField = BKAsyncLogReader.class.getDeclaredField("readAheadReader");
        readAheadReaderField.setAccessible(true);
        readAheadReaderField.set(reader, readAheadReader);

        // A truncated record makes LogRecord.Reader throw an unchecked exception while decoding.
        ByteBuf truncatedEntry = Unpooled.wrappedBuffer(new byte[] {1, 2, 3, 4});
        Entry.Reader entryReader = Entry.newBuilder()
                .setEntry(truncatedEntry)
                .setLogSegmentInfo(1L, 0L)
                .setEntryId(0L)
                .setEnvelopeEntry(false)
                .buildReader();
        when(readAheadReader.getNextReadAheadEntry(anyLong(), any(TimeUnit.class))).thenReturn(entryReader);

        CompletableFuture<LogRecordWithDLSN> readFuture = reader.readNext();
        Throwable escapedException = null;
        try {
            reader.run();
        } catch (RuntimeException exc) {
            escapedException = exc;
        }

        try {
            readFuture.get(2, TimeUnit.SECONDS);
            fail("Expected the pending read request to complete exceptionally");
        } catch (ExecutionException expected) {
            // Expected once the background reader handles the decoding exception.
        } catch (TimeoutException exc) {
            fail("Pending read request was not completed after decode exception "
                    + escapedException + " escaped run()");
        }
    }

}
