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
package org.apache.distributedlog.impl.logsegment;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.distributedlog.DistributedLogConfiguration;
import org.apache.distributedlog.Entry;
import org.apache.distributedlog.LogSegmentMetadata;
import org.apache.distributedlog.injector.AsyncFailureInjector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Test {@link BKLogSegmentEntryReader} handling of corrupted cached entries.
 */
public class TestBKLogSegmentEntryReaderCorruptedEntry {

    @Test
    @Timeout(60)
    public void testReadNextFailsWhenCachedEntryCannotBeDeserialized() throws Exception {
        DistributedLogConfiguration conf = new DistributedLogConfiguration();
        conf.setNumPrefetchEntriesPerLogSegment(1);
        conf.setMaxPrefetchEntriesPerLogSegment(1);

        LogSegmentMetadata metadata = mock(LogSegmentMetadata.class);
        when(metadata.getLogSegmentSequenceNumber()).thenReturn(1L);
        when(metadata.getStartSequenceId()).thenReturn(0L);
        when(metadata.getEnvelopeEntries()).thenReturn(true);
        when(metadata.getLogSegmentId()).thenReturn(1L);
        when(metadata.getZNodeName()).thenReturn("test-segment");

        LedgerHandle lh = mock(LedgerHandle.class);
        when(lh.isClosed()).thenReturn(true);
        when(lh.getLastAddConfirmed()).thenReturn(0L);

        // Shorter than the 13-byte enveloped entry header.
        ByteBuf corruptedBuffer = Unpooled.wrappedBuffer(new byte[] {1, 0, 0, 0, 0});
        LedgerEntry ledgerEntry = mock(LedgerEntry.class);
        when(ledgerEntry.getEntryId()).thenReturn(0L);
        when(ledgerEntry.getEntryBuffer()).thenReturn(corruptedBuffer);
        Enumeration<LedgerEntry> entries = Collections.enumeration(Collections.singletonList(ledgerEntry));

        doAnswer(invocation -> {
            AsyncCallback.ReadCallback cb = invocation.getArgument(2);
            cb.readComplete(BKException.Code.OK, lh, entries, invocation.getArgument(3));
            return null;
        }).when(lh).asyncReadEntries(anyLong(), anyLong(), any(AsyncCallback.ReadCallback.class), any());

        OrderedScheduler scheduler = OrderedScheduler.newSchedulerBuilder()
                .name("test-bk-logsegment-entry-reader-corrupted-entry")
                .numThreads(1)
                .build();
        try {
            BKLogSegmentEntryReader reader = new BKLogSegmentEntryReader(
                    metadata, lh, 0L, mock(BookKeeper.class), scheduler, conf,
                    NullStatsLogger.INSTANCE, AsyncFailureInjector.NULL);
            reader.start();

            CompletableFuture<List<Entry.Reader>> readFuture = reader.readNext(1);
            try {
                readFuture.get(10, TimeUnit.SECONDS);
                fail("The read request should fail when a cached entry cannot be deserialized");
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof IndexOutOfBoundsException,
                        "Expected the reader to fail with the exception thrown while reading the cached entry, "
                        + "but got " + e.getCause());
            } catch (TimeoutException e) {
                fail("The pending read request was never completed after processReadEntry threw an unchecked "
                        + "exception; the reader is stalled");
            }
        } finally {
            scheduler.shutdown();
        }
    }
}
