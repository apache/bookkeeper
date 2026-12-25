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
import java.util.ArrayList;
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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    @Timeout(60)
    public void testReleasesCacheEntryReferenceAfterSuccessfulRead(int numEntries) throws Exception {
        // The buffers delivered for the first ledger entries. The initial refCnt of 1
        // is the single reference the bookie client hands to the read path: the
        // CacheEntry owns it until the entry is delivered to a read request.
        final List<ByteBuf> entryBuffers = new ArrayList<>();
        final List<LedgerEntry> ledgerEntries = new ArrayList<>();
        for (int i = 0; i < numEntries; i++) {
            ByteBuf entryBuffer = Unpooled.buffer(64);
            assertEquals(1, entryBuffer.refCnt());
            LedgerEntry ledgerEntry = mock(LedgerEntry.class);
            when(ledgerEntry.getEntryId()).thenReturn((long) i);
            when(ledgerEntry.getEntryBuffer()).thenReturn(entryBuffer);
            entryBuffers.add(entryBuffer);
            ledgerEntries.add(ledgerEntry);
        }

        LedgerHandle lh = mock(LedgerHandle.class);
        when(lh.isClosed()).thenReturn(true);
        when(lh.getLastAddConfirmed()).thenReturn(5L);
        // complete reads of the first entries synchronously; leave any other read
        // (e.g. the prefetch issued after the entries are consumed) outstanding
        doAnswer(invocation -> {
            long firstEntry = invocation.getArgument(0);
            if (firstEntry < numEntries) {
                AsyncCallback.ReadCallback cb = invocation.getArgument(2);
                cb.readComplete(BKException.Code.OK, lh,
                        Collections.enumeration(
                                Collections.singletonList(ledgerEntries.get((int) firstEntry))),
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
        conf.setNumPrefetchEntriesPerLogSegment(numEntries);
        conf.setMaxPrefetchEntriesPerLogSegment(numEntries);

        BKLogSegmentEntryReader reader = new BKLogSegmentEntryReader(
                metadata, lh, 0L, mock(BookKeeper.class), scheduler, conf,
                NullStatsLogger.INSTANCE, AsyncFailureInjector.NULL);
        try {
            reader.start();
            List<Entry.Reader> readers =
                    Utils.ioResult(reader.readNext(numEntries), 30, TimeUnit.SECONDS);
            assertEquals(numEntries, readers.size());

            // After the read, each delivered buffer must only be referenced by the
            // Entry.Reader returned to the caller (the slice taken by
            // Entry.Builder#setEntry). The read-ahead cache must have released the
            // reference it held on the buffer.
            for (int i = 0; i < numEntries; i++) {
                assertEquals(1, entryBuffers.get(i).refCnt(),
                        "the read-ahead cache must release its reference on the buffer of entry "
                                + i + " once the entry is handed to the read request");
            }

            // Releasing an entry reader releases the last reference on its buffer.
            for (int i = 0; i < numEntries; i++) {
                readers.get(i).release();
                assertEquals(0, entryBuffers.get(i).refCnt(),
                        "the buffer of entry " + i
                                + " must be fully released once its entry reader is released");
            }
        } finally {
            Utils.closeQuietly(reader);
            for (ByteBuf entryBuffer : entryBuffers) {
                while (entryBuffer.refCnt() > 0) {
                    entryBuffer.release();
                }
            }
        }
    }
}
