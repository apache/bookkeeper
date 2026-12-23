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

import com.google.common.collect.Lists;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.distributedlog.config.DynamicDistributedLogConfiguration;
import org.apache.distributedlog.logsegment.LogSegmentEntryReader;
import org.apache.distributedlog.logsegment.LogSegmentEntryStore;
import org.apache.distributedlog.logsegment.LogSegmentEntryWriter;
import org.apache.distributedlog.logsegment.LogSegmentRandomAccessEntryReader;
import org.apache.distributedlog.metadata.LogMetadataForWriter;
import org.apache.distributedlog.util.Allocator;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Test that {@link ReadUtils} releases the {@link Entry.Reader}s of a batch
 * when reading their records fails, the same way it does on the success path
 * where every reader is drained and released.
 */
public class TestReadUtilsReleaseOnEntryFailure {

    private ExecutorService executor;

    @Before
    public void setup() {
        executor = Executors.newSingleThreadExecutor();
    }

    @After
    public void teardown() {
        executor.shutdownNow();
    }

    @Test(timeout = 60000)
    public void testReadersAfterFailedEntryAreReleased() throws Exception {
        // a batch of three entries, where the middle one fails while its records are read
        FakeEntryReader first = new FakeEntryReader(0, false);
        FakeEntryReader failed = new FakeEntryReader(1, true);
        FakeEntryReader last = new FakeEntryReader(2, false);

        LogSegmentMetadata segment = new LogSegmentMetadata.LogSegmentMetadataBuilder(
                "/testReadersAfterFailedEntryAreReleased",
                LogSegmentMetadata.LEDGER_METADATA_CURRENT_LAYOUT_VERSION, 1L, 0L)
                .setLastEntryId(2L)
                .build();

        LogSegmentEntryStore entryStore = new FakeEntryStore(
                new FakeSegmentReader(2L, Lists.newArrayList(first, failed, last)));

        CompletableFuture<LogRecordWithDLSN> future = ReadUtils.asyncReadLastRecord(
                "test-stream", segment, false /* fence */, false /* includeControl */,
                false /* includeEndOfStream */, 3 /* scanStartBatchSize */,
                16 /* scanMaxBatchSize */, new AtomicInteger(0), executor, entryStore);

        try {
            future.get(10, TimeUnit.SECONDS);
            fail("the read should fail with the corrupt entry");
        } catch (ExecutionException e) {
            assertTrue("the failure should be the IOException of the corrupt entry, was: " + e.getCause(),
                    e.getCause() instanceof IOException);
        }

        // every reader of the batch must have released its buffer: the visited ones
        // release it themselves when they are exhausted or when reading fails, and
        // the ones after the failed entry must be released by ReadUtils, because
        // nothing visits them anymore
        assertTrue("the reader after the failed entry must be released",
                last.released.await(5, TimeUnit.SECONDS));
        assertEquals("buffer of the first entry", 0, first.refCnt());
        assertEquals("buffer of the failed entry", 0, failed.refCnt());
        assertEquals("buffer of the last entry", 0, last.refCnt());
    }

    /**
     * A fake {@link Entry.Reader} holding a reference counted buffer, like
     * {@link EnvelopedEntryReader} does: it releases the buffer when the entry
     * is exhausted, and when reading one of its records fails.
     */
    private static final class FakeEntryReader implements Entry.Reader {

        private final long entryId;
        private final boolean corrupt;
        private final ByteBuf buf = Unpooled.buffer(16);
        private final CountDownLatch released = new CountDownLatch(1);
        private boolean releaseCalled = false;

        FakeEntryReader(long entryId, boolean corrupt) {
            this.entryId = entryId;
            this.corrupt = corrupt;
        }

        @Override
        public long getLSSN() {
            return 0;
        }

        @Override
        public long getEntryId() {
            return entryId;
        }

        @Override
        public LogRecordWithDLSN nextRecord() throws IOException {
            if (corrupt) {
                // like EnvelopedEntryReader: release the buffer, then fail
                release();
                throw new IOException("corrupted entry " + entryId);
            }
            // the entry is exhausted: like EnvelopedEntryReader, release and return null
            release();
            return null;
        }

        @Override
        public boolean skipTo(long txId) throws IOException {
            return false;
        }

        @Override
        public boolean skipTo(DLSN dlsn) throws IOException {
            return false;
        }

        @Override
        public void release() {
            if (!releaseCalled) {
                releaseCalled = true;
                released.countDown();
                buf.release();
            }
        }

        int refCnt() {
            return buf.refCnt();
        }
    }

    /**
     * A fake {@link LogSegmentRandomAccessEntryReader} returning a fixed list of entries.
     */
    private static final class FakeSegmentReader implements LogSegmentRandomAccessEntryReader {

        private final long lastAddConfirmed;
        private final List<Entry.Reader> entries;

        FakeSegmentReader(long lastAddConfirmed, List<Entry.Reader> entries) {
            this.lastAddConfirmed = lastAddConfirmed;
            this.entries = entries;
        }

        @Override
        public CompletableFuture<List<Entry.Reader>> readEntries(long startEntryId, long endEntryId) {
            return CompletableFuture.completedFuture(entries);
        }

        @Override
        public long getLastAddConfirmed() {
            return lastAddConfirmed;
        }

        @Override
        public CompletableFuture<Void> asyncClose() {
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * A fake {@link LogSegmentEntryStore} that only opens the fake random access reader.
     */
    private static final class FakeEntryStore implements LogSegmentEntryStore {

        private final LogSegmentRandomAccessEntryReader reader;

        FakeEntryStore(LogSegmentRandomAccessEntryReader reader) {
            this.reader = reader;
        }

        @Override
        public CompletableFuture<LogSegmentMetadata> deleteLogSegment(LogSegmentMetadata segment) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Allocator<LogSegmentEntryWriter, Object> newLogSegmentAllocator(
                LogMetadataForWriter metadata, DynamicDistributedLogConfiguration dynConf) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<LogSegmentEntryReader> openReader(LogSegmentMetadata segment,
                                                                   long startEntryId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<LogSegmentRandomAccessEntryReader> openRandomAccessReader(
                LogSegmentMetadata segment, boolean fence) {
            return CompletableFuture.completedFuture(reader);
        }
    }
}