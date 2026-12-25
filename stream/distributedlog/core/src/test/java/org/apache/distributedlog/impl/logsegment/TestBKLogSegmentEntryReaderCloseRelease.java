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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.Enumeration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.distributedlog.DistributedLogConfiguration;
import org.apache.distributedlog.LogSegmentMetadata;
import org.apache.distributedlog.injector.AsyncFailureInjector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Tests for the interaction between a read callback that completes a read-ahead
 * cache entry and the release of the cached entries during close, as described in
 * apache/bookkeeper issue 5089.
 */
public class TestBKLogSegmentEntryReaderCloseRelease {

    @Test
    @Timeout(60)
    public void testReadCallbackAfterCloseReleasesEntryBufferOnlyOnce() throws Exception {
        LedgerHandle lh = mock(LedgerHandle.class);
        LogSegmentMetadata metadata = mock(LogSegmentMetadata.class);
        DistributedLogConfiguration conf = new DistributedLogConfiguration();
        // no prefetching, so that the read-ahead queue only holds the entry of this test
        conf.setNumPrefetchEntriesPerLogSegment(0);
        conf.setMaxPrefetchEntriesPerLogSegment(0);
        BKLogSegmentEntryReader reader = new BKLogSegmentEntryReader(metadata, lh, 0L,
                mock(BookKeeper.class), mock(OrderedScheduler.class), conf,
                NullStatsLogger.INSTANCE, AsyncFailureInjector.NULL);

        // a single read-ahead cache entry, as created by prefetchIfNecessary()
        long entryId = 0L;
        Class<?> cacheEntryClass = cacheEntryClass();
        Constructor<?> cacheEntryConstructor =
                cacheEntryClass.getDeclaredConstructor(BKLogSegmentEntryReader.class, long.class);
        cacheEntryConstructor.setAccessible(true);
        Object cacheEntry = cacheEntryConstructor.newInstance(reader, entryId);
        // CacheEntry is private, so the queue returned by the accessor is used as a raw type
        @SuppressWarnings("unchecked")
        LinkedBlockingQueue<Object> readAheadEntries = (LinkedBlockingQueue<Object>) (LinkedBlockingQueue<?>)
                reader.getReadAheadEntries();
        readAheadEntries.add(cacheEntry);

        // the ledger entry the bookie read callback delivers, with its buffer at refCnt 1
        ByteBuf entryBuffer = Unpooled.buffer(16);
        LedgerEntry ledgerEntry = mock(LedgerEntry.class);
        when(ledgerEntry.getEntryId()).thenReturn(entryId);
        when(ledgerEntry.getEntryBuffer()).thenReturn(entryBuffer);
        assertEquals(1, entryBuffer.refCnt());

        // the interleaving of apache/bookkeeper#5089, fixed in order:
        // 1. asyncClose() has set the close promise, so the reader is closed
        Field closePromiseField = BKLogSegmentEntryReader.class.getDeclaredField("closePromise");
        closePromiseField.setAccessible(true);
        closePromiseField.set(reader, new CompletableFuture<Void>());
        assertTrue(reader.isClosed(), "The reader should be closed");

        // 2. a bookie read callback for the cache entry that is still in the read-ahead
        // queue completes. CacheEntry#complete() sees the closed reader and releases the
        // entry buffer. It must not store the released entry in the cache entry.
        Method readComplete = cacheEntryClass.getMethod(
                "readComplete", int.class, LedgerHandle.class, Enumeration.class, Object.class);
        readComplete.setAccessible(true);
        readComplete.invoke(cacheEntry, BKException.Code.OK, lh,
                Collections.enumeration(Collections.singletonList(ledgerEntry)), null);
        assertEquals(0, entryBuffer.refCnt(), "The read callback should have released the entry buffer");

        // 3. the close drain of asyncClose() releases the cached entries. It must not
        // release the entry buffer a second time.
        Method releaseAllCachedEntries = BKLogSegmentEntryReader.class.getDeclaredMethod("releaseAllCachedEntries");
        releaseAllCachedEntries.setAccessible(true);
        try {
            releaseAllCachedEntries.invoke(reader);
        } catch (InvocationTargetException e) {
            fail("The close drain released the entry buffer a second time: " + e.getCause());
        }
        assertEquals(0, entryBuffer.refCnt(), "The entry buffer should have been released exactly once");
    }

    private static Class<?> cacheEntryClass() {
        for (Class<?> candidate : BKLogSegmentEntryReader.class.getDeclaredClasses()) {
            if ("CacheEntry".equals(candidate.getSimpleName())) {
                return candidate;
            }
        }
        throw new AssertionError("The CacheEntry inner class was not found");
    }
}
