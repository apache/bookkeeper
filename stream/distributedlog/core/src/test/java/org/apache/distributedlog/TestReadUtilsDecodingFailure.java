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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.distributedlog.logsegment.LogSegmentEntryStore;
import org.apache.distributedlog.logsegment.LogSegmentRandomAccessEntryReader;
import org.junit.Test;

/**
 * Test that {@link ReadUtils} completes its promise when decoding a corrupted entry throws unchecked.
 */
public class TestReadUtilsDecodingFailure {

    @Test(timeout = 60000)
    public void testAsyncReadRecordCompletesExceptionallyOnCorruptedEntry() throws Exception {
        // A one-byte entry cannot satisfy the first 8-byte long read of a record.
        ByteBuf entryBuf = Unpooled.wrappedBuffer(new byte[] { 1 });
        // the builder retains a slice of the buffer, so the entry reader owns one reference
        // on top of the one held here
        Entry.Reader corruptedEntry = Entry.newBuilder()
                .setLogSegmentInfo(1L, 0L)
                .setEntryId(0L)
                .setEnvelopeEntry(false)
                .setEntry(entryBuf)
                .buildReader();

        entryBuf.release();

        LogSegmentRandomAccessEntryReader reader = mock(LogSegmentRandomAccessEntryReader.class);
        when(reader.getLastAddConfirmed()).thenReturn(0L);
        when(reader.readEntries(anyLong(), anyLong()))
                .thenReturn(CompletableFuture.completedFuture(Collections.singletonList(corruptedEntry)));
        when(reader.asyncClose()).thenReturn(FutureUtils.Void());

        LogSegmentMetadata metadata = mock(LogSegmentMetadata.class);
        LogSegmentEntryStore entryStore = mock(LogSegmentEntryStore.class);
        when(entryStore.openRandomAccessReader(metadata, false))
                .thenReturn(CompletableFuture.completedFuture(reader));

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            CompletableFuture<LogRecordWithDLSN> future = ReadUtils.asyncReadLastRecord(
                    "test-stream",
                    metadata,
                    false,
                    false,
                    false,
                    2,
                    16,
                    new AtomicInteger(0),
                    executor,
                    entryStore);
            try {
                future.get(5, TimeUnit.SECONDS);
                fail("Expected the read future to complete exceptionally");
            } catch (TimeoutException e) {
                fail("Read future never completed after decoding threw an unchecked exception");
            } catch (ExecutionException e) {
                assertTrue("Expected IndexOutOfBoundsException but got " + e.getCause(),
                        e.getCause() instanceof IndexOutOfBoundsException);
            }
            assertEquals("the buffer of the corrupted entry must be released by the failed read",
                    0, entryBuf.refCnt());
        } finally {
            executor.shutdownNow();
        }
    }
}
