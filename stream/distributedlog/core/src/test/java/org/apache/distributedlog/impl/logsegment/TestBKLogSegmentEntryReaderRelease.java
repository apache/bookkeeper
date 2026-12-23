/**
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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.distributedlog.DLMTestUtil;
import org.apache.distributedlog.DLSN;
import org.apache.distributedlog.DistributedLogConfiguration;
import org.apache.distributedlog.Entry;
import org.apache.distributedlog.LogRecordWithDLSN;
import org.apache.distributedlog.LogSegmentMetadata;
import org.apache.distributedlog.exceptions.ReadCancelledException;
import org.apache.distributedlog.injector.AsyncFailureInjector;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests that the {@link Entry.Reader}s already added to a pending read request are released when
 * the request fails.
 *
 * When a reader is closed while a read request is in progress, {@code asyncClose()} fails the
 * pending requests via {@code cancelAllPendingReads()} ({@code PendingReadRequest#completeExceptionally}).
 * Before the fix, the {@link Entry.Reader}s that were already collected in
 * {@code PendingReadRequest#entries} were dropped without {@link Entry.Reader#release()} being
 * called, leaking the buffers they hold. See https://github.com/apache/bookkeeper/issues/5084.
 */
public class TestBKLogSegmentEntryReaderRelease {
    private static final long LEDGER_ID = 1000L;
    private static final long FIRST_TX_ID = 1L;
    private static final long LAST_TX_ID = 100L;
    private static final long LOG_SEGMENT_SEQ_NO = 1L;
    private static final int NUM_ENTRIES = 4;
    private static final long LAC = NUM_ENTRIES - 1;

    private final List<ReleaseTrackingReader> createdReaders = new CopyOnWriteArrayList<>();
    private final CountDownLatch enteredSecondEntry = new CountDownLatch(1);
    private final CountDownLatch releaseSecondEntry = new CountDownLatch(1);
    private final AtomicInteger processCount = new AtomicInteger();
    private OrderedScheduler scheduler;
    private TrackingEntryReader reader;

    @Before
    public void setup() {
        scheduler = OrderedScheduler.newSchedulerBuilder()
                .name("test-bk-logsegment-entry-reader-release")
                .numThreads(1)
                .build();
    }

    @After
    public void teardown() {
        if (null != scheduler) {
            scheduler.shutdown();
        }
    }

    @Test(timeout = 60000)
    public void testEntryReadersAreReleasedWhenReaderIsClosedWithPendingReadRequest() throws Exception {
        // A completed log segment holding NUM_ENTRIES entries (entry ids 0..NUM_ENTRIES - 1).
        LogSegmentMetadata metadata = DLMTestUtil.completedLogSegment(
                "/ledgers/0/default/testSegment", LEDGER_ID, FIRST_TX_ID, LAST_TX_ID,
                NUM_ENTRIES, LOG_SEGMENT_SEQ_NO, LAC, -1L);

        Map<Long, LedgerEntry> entriesByEntryId = new HashMap<>();
        for (long entryId = 0; entryId < NUM_ENTRIES; entryId++) {
            LedgerEntry entry = mock(LedgerEntry.class);
            when(entry.getEntryId()).thenReturn(entryId);
            ByteBuf buffer = Unpooled.wrappedBuffer(Long.toString(entryId).getBytes(UTF_8));
            // asyncClose() releases the cached entries; keep extra references so that the entries
            // that are still being processed remain usable while the reader is closing.
            buffer.retain();
            buffer.retain();
            when(entry.getEntryBuffer()).thenReturn(buffer);
            entriesByEntryId.put(entryId, entry);
        }

        // The ledger handle of a completed segment: closed, last add confirmed is LAC, and every
        // read returns exactly the entry that was requested.
        LedgerHandle lh = mock(LedgerHandle.class);
        when(lh.isClosed()).thenReturn(true);
        when(lh.getLastAddConfirmed()).thenReturn(LAC);
        doAnswer(invocation -> {
            long entryId = invocation.getArgument(0);
            AsyncCallback.ReadCallback callback = invocation.getArgument(2);
            callback.readComplete(BKException.Code.OK, lh,
                    Collections.enumeration(Collections.singletonList(entriesByEntryId.get(entryId))), null);
            return null;
        }).when(lh).asyncReadEntries(anyLong(), anyLong(), any(AsyncCallback.ReadCallback.class), any());

        DistributedLogConfiguration conf = new DistributedLogConfiguration();
        conf.setNumPrefetchEntriesPerLogSegment(NUM_ENTRIES);
        conf.setMaxPrefetchEntriesPerLogSegment(NUM_ENTRIES);

        // The BookKeeper client is only used when the segment metadata transitions from
        // in-progress to completed, which never happens in this test.
        reader = new TrackingEntryReader(metadata, lh, null, scheduler, conf);
        // start() prefetches all entries of the segment; the mock completes them synchronously.
        reader.start();
        assertEquals(NUM_ENTRIES, reader.getReadAheadEntries().size());
        assertEquals(0, reader.numOutstandingEntries);

        // Ask for all cached entries: the reader builds an Entry.Reader for each of them and adds
        // it to the pending read request, one entry at a time.
        CompletableFuture<List<Entry.Reader>> future = reader.readNext(NUM_ENTRIES);
        try {
            // Wait until the first Entry.Reader has been added to the pending read request and
            // the reader is paused while building the reader for the second entry.
            assertTrue("The reader did not start processing the entries in time",
                    enteredSecondEntry.await(10, TimeUnit.SECONDS));

            // Close the reader while an Entry.Reader is already added to the pending read request:
            // asyncClose() fails the request via cancelAllPendingReads() with
            // ReadCancelledException.
            reader.asyncClose();
            try {
                future.get(10, TimeUnit.SECONDS);
                fail("Expected the pending read request to fail with ReadCancelledException");
            } catch (ExecutionException ee) {
                assertTrue("Expected ReadCancelledException but got: " + ee.getCause(),
                        ee.getCause() instanceof ReadCancelledException);
            }

            // The Entry.Reader that was already added to the request when it failed must be
            // released; before the fix it is dropped without release(), leaking its buffer.
            assertEquals(1, createdReaders.size());
            ReleaseTrackingReader tracked = createdReaders.get(0);
            assertTrue("The Entry.Reader for entry " + tracked.getEntryId()
                            + " was added to the pending read request when the reader was closed "
                            + "(the request then failed with ReadCancelledException), but release() "
                            + "was never called on it: the Entry.Reader is leaked",
                    tracked.getReleaseCount() > 0);
        } finally {
            // Let the paused reader thread finish, whatever happened above.
            releaseSecondEntry.countDown();
        }
    }

    @Test(timeout = 60000)
    public void testAddEntryAfterRequestFailedReleasesTheReader() throws Exception {
        BKLogSegmentEntryReader.PendingReadRequest request = newIdleReader().new PendingReadRequest(2);
        ReleaseTrackingReader first = newTrackingReader(0L);
        ReleaseTrackingReader late = newTrackingReader(1L);

        request.addEntry(first);
        request.completeExceptionally(new ReadCancelledException("test", "cancelled"));
        assertEquals("The reader collected before the failure must be released once",
                1, first.getReleaseCount());

        // nobody else owns a reader that is added after the request failed
        request.addEntry(late);
        assertEquals("A reader added after the request failed must be released",
                1, late.getReleaseCount());
        assertEquals("The reader collected before the failure must not be released twice",
                1, first.getReleaseCount());
        assertTrue("A failed request must not ask for more entries", request.hasReadEnoughEntries());
    }

    @Test(timeout = 60000)
    public void testCompleteAfterRequestFailedDoesNotHandOverTheReaders() throws Exception {
        BKLogSegmentEntryReader.PendingReadRequest request = newIdleReader().new PendingReadRequest(1);
        ReleaseTrackingReader tracked = newTrackingReader(0L);

        request.addEntry(tracked);
        request.completeExceptionally(new ReadCancelledException("test", "cancelled"));
        request.complete();

        assertEquals(1, tracked.getReleaseCount());
        try {
            request.getPromise().get(10, TimeUnit.SECONDS);
            fail("Expected the failed request to stay failed");
        } catch (ExecutionException ee) {
            assertTrue("Expected ReadCancelledException but got: " + ee.getCause(),
                    ee.getCause() instanceof ReadCancelledException);
        }
    }

    @Test(timeout = 60000)
    public void testFailingACompletedRequestDoesNotReleaseTheHandedOverReaders() throws Exception {
        BKLogSegmentEntryReader.PendingReadRequest request = newIdleReader().new PendingReadRequest(1);
        ReleaseTrackingReader tracked = newTrackingReader(0L);

        request.addEntry(tracked);
        assertTrue(request.hasReadEnoughEntries());
        request.complete();
        // the caller owns the readers now
        request.completeExceptionally(new ReadCancelledException("test", "cancelled"));

        assertEquals("Readers handed over to the caller must not be released by the reader",
                0, tracked.getReleaseCount());
        assertEquals(Collections.singletonList(tracked), request.getPromise().get(10, TimeUnit.SECONDS));
    }

    private BKLogSegmentEntryReader newIdleReader() throws Exception {
        LogSegmentMetadata metadata = DLMTestUtil.completedLogSegment(
                "/ledgers/0/default/testSegment", LEDGER_ID, FIRST_TX_ID, LAST_TX_ID,
                NUM_ENTRIES, LOG_SEGMENT_SEQ_NO, LAC, -1L);
        LedgerHandle lh = mock(LedgerHandle.class);
        when(lh.isClosed()).thenReturn(true);
        when(lh.getLastAddConfirmed()).thenReturn(LAC);
        // not started: no entry is prefetched, the pending request is driven by the test directly
        return new TrackingEntryReader(metadata, lh, null, scheduler, new DistributedLogConfiguration());
    }

    private static ReleaseTrackingReader newTrackingReader(long entryId) throws IOException {
        ByteBuf buffer = Unpooled.wrappedBuffer(Long.toString(entryId).getBytes(UTF_8));
        LedgerEntry entry = mock(LedgerEntry.class);
        when(entry.getEntryId()).thenReturn(entryId);
        when(entry.getEntryBuffer()).thenReturn(buffer);
        return new ReleaseTrackingReader(Entry.newBuilder()
                .setLogSegmentInfo(LOG_SEGMENT_SEQ_NO, 0L)
                .setEntryId(entryId)
                .setEnvelopeEntry(false)
                .setEntry(buffer)
                .buildReader());
    }

    private class TrackingEntryReader extends BKLogSegmentEntryReader {
        TrackingEntryReader(LogSegmentMetadata metadata,
                            LedgerHandle lh,
                            BookKeeper bk,
                            OrderedScheduler scheduler,
                            DistributedLogConfiguration conf) {
            super(metadata, lh, 0L, bk, scheduler, conf, NullStatsLogger.INSTANCE,
                    AsyncFailureInjector.NULL);
        }

        @Override
        Entry.Reader processReadEntry(LedgerEntry entry) throws IOException {
            if (processCount.incrementAndGet() == 2) {
                // Pause after the first Entry.Reader was added to the pending read request, so
                // that the test can close the reader at a deterministic point.
                enteredSecondEntry.countDown();
                try {
                    if (!releaseSecondEntry.await(30, TimeUnit.SECONDS)) {
                        throw new IOException("Timed out waiting to resume processing the second entry");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
            ReleaseTrackingReader tracked = new ReleaseTrackingReader(super.processReadEntry(entry));
            createdReaders.add(tracked);
            return tracked;
        }
    }

    private static class ReleaseTrackingReader implements Entry.Reader {
        private final Entry.Reader delegate;
        private final AtomicInteger releaseCount = new AtomicInteger();

        ReleaseTrackingReader(Entry.Reader delegate) {
            this.delegate = delegate;
        }

        @Override
        public long getLSSN() {
            return delegate.getLSSN();
        }

        @Override
        public long getEntryId() {
            return delegate.getEntryId();
        }

        @Override
        public LogRecordWithDLSN nextRecord() throws IOException {
            return delegate.nextRecord();
        }

        @Override
        public boolean skipTo(long txId) throws IOException {
            return delegate.skipTo(txId);
        }

        @Override
        public boolean skipTo(DLSN dlsn) throws IOException {
            return delegate.skipTo(dlsn);
        }

        @Override
        public void release() {
            releaseCount.incrementAndGet();
            delegate.release();
        }

        int getReleaseCount() {
            return releaseCount.get();
        }
    }
}