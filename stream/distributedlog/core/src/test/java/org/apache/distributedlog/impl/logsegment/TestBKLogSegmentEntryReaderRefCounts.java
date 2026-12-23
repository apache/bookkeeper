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
 * Unless required by applicable law or agreed to in writing
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.distributedlog.impl.logsegment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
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
import org.apache.distributedlog.util.Utils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Tests that {@link BKLogSegmentEntryReader} releases the reference it holds on
 * a delivered {@link LedgerEntry} buffer after handing the entry to a read
 * request. See apache/bookkeeper#5061: the finally block of
 * {@code readEntriesFromReadAheadCache} called
 * {@code ReferenceCountUtil.release(removedEntry)}, which is a no-op because
 * {@code CacheEntry} is not a Netty {@code ReferenceCounted}, so the cache's own
 * reference on the delivered buffer was never released.
 */
public class TestBKLogSegmentEntryReaderRefCounts {

    private OrderedScheduler scheduler;

    @BeforeEach
    public void setup() {
        scheduler = OrderedScheduler.newSchedulerBuilder()
                .name("test-bk-logsegment-entry-reader-refcounts")
                .numThreads(1)
                .build();
    }

    @AfterEach
    public void teardown() {
        if (null != scheduler) {
            scheduler.shutdown();
        }
    }

    @Test
    @Timeout(60)
    public void testReleasesCacheEntryReferenceAfterSuccessfulRead() throws Exception {
        // The buffer delivered for ledger entry 0. Its initial refCnt of 1 is the
        // single reference the bookie client hands to the read path: the CacheEntry
        // owns it until the entry is delivered to a read request.
        final ByteBuf entryBuffer = Unpooled.buffer(64);
        assertEquals(1, entryBuffer.refCnt());

        LedgerEntry ledgerEntry = mock(LedgerEntry.class);
        when(ledgerEntry.getEntryId()).thenReturn(0L);
        when(ledgerEntry.getEntryBuffer()).thenReturn(entryBuffer);

        LedgerHandle lh = mock(LedgerHandle.class);
        when(lh.isClosed()).thenReturn(true);
        when(lh.getLastAddConfirmed()).thenReturn(5L);
        // complete reads of entry 0 synchronously with ledgerEntry; leave any other
        // read (e.g. the prefetch issued after entry 0 is consumed) outstanding
        doAnswer(invocation -> {
            long firstEntry = invocation.getArgument(0);
            if (firstEntry == 0) {
                AsyncCallback.ReadCallback cb = invocation.getArgument(2);
                cb.readComplete(BKException.Code.OK, lh,
                        Collections.enumeration(Collections.singletonList(ledgerEntry)),
                        invocation.getArgument(3));
            }
            return null;
        }).when(lh).asyncReadEntries(anyLong(), anyLong(),
                any(AsyncCallback.ReadCallback.class), any());
        doAnswer(invocation -> {
            AsyncCallback.CloseCallback cb = invocation.getArgument(0);
            cb.closeComplete(BKException.Code.OK, lh, invocation.getArgument(1));
            return null;
        }).when(lh).asyncClose(any(AsyncCallback.CloseCallback.class), any());

        LogSegmentMetadata metadata = mock(LogSegmentMetadata.class);
        when(metadata.getLogSegmentId()).thenReturn(1L);
        when(metadata.getLogSegmentSequenceNumber()).thenReturn(1L);
        when(metadata.getStartSequenceId()).thenReturn(0L);
        // non-enveloped entries: the entry reader takes the buffer as-is, without
        // parsing it, so the test does not need a valid envelope
        when(metadata.getEnvelopeEntries()).thenReturn(false);
        when(metadata.getZNodeName()).thenReturn("/ledgers/0000000000000001/segment_0000000001");

        DistributedLogConfiguration conf = new DistributedLogConfiguration();
        conf.setNumPrefetchEntriesPerLogSegment(1);
        conf.setMaxPrefetchEntriesPerLogSegment(1);

        BKLogSegmentEntryReader reader = new BKLogSegmentEntryReader(
                metadata, lh, 0L, mock(BookKeeper.class), scheduler, conf,
                NullStatsLogger.INSTANCE, AsyncFailureInjector.NULL);
        try {
            reader.start();
            List<Entry.Reader> readers = Utils.ioResult(reader.readNext(1), 30, TimeUnit.SECONDS);
            assertEquals(1, readers.size());

            // After the read, the delivered buffer must only be referenced by the
            // Entry.Reader returned to the caller (the slice taken by
            // Entry.Builder#setEntry). The read-ahead cache must have released the
            // reference it held on the buffer.
            assertEquals(1, entryBuffer.refCnt(),
                    "the read-ahead cache must release its reference on the delivered "
                            + "entry buffer once the entry is handed to the read request");

            // Releasing the entry reader releases the last reference.
            readers.get(0).release();
            assertEquals(0, entryBuffer.refCnt(),
                    "the entry buffer must be fully released once the entry reader is released");
        } finally {
            Utils.closeQuietly(reader);
            while (entryBuffer.refCnt() > 0) {
                entryBuffer.release();
            }
        }
    }
}
