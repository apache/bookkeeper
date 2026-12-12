/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.bookkeeper.bookie.storage.ldb;

import com.google.common.collect.Iterables;
import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import lombok.CustomLog;
import org.apache.bookkeeper.bookie.Bookie;
import org.apache.bookkeeper.bookie.EntryLocation;
import org.apache.bookkeeper.bookie.storage.ldb.KeyValueStorage.Batch;
import org.apache.bookkeeper.bookie.storage.ldb.KeyValueStorageFactory.DbConfigType;
import org.apache.bookkeeper.common.util.MathUtils;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.stats.StatsLogger;
import org.apache.bookkeeper.util.collections.ConcurrentLongHashSet;

/**
 * Maintains an index of the entry locations in the EntryLogger.
 *
 * <p>For each ledger multiple entries are stored in the same "record", represented
 * by the {@link LedgerIndexPage} class.
 */
@CustomLog
public class EntryLocationIndex implements Closeable {

    static final String LAST_ENTRY_CACHE_MAX_SIZE = "dbStorage_lastEntryCacheMaxSize";
    private static final long DEFAULT_LAST_ENTRY_CACHE_MAX_SIZE = 100_000;
    private static final float LAST_ENTRY_CACHE_FILL_FACTOR = 0.66f;
    private static final int LAST_ENTRY_CACHE_CONCURRENCY_LEVEL = 16;

    private final KeyValueStorage locationsDb;
    private final ConcurrentLongHashSet deletedLedgers = ConcurrentLongHashSet.newBuilder().build();
    private final LastEntryCache lastEntryCache;
    private final boolean lastEntryCacheEnabled;
    // Per-stripe write stamps. A writer bumps the stamp of its ledger (after its rows are flushed and before it
    // publishes to the cache); a reader that read RocksDB publishes its value and then verifies that the stamp
    // did not move and the ledger was not deleted, otherwise it removes what it just published. Eviction can
    // therefore never make a stale reader value win over a newer writer value.
    private static final int STAMPS = 1024;
    private final AtomicLongArray writeStamps = new AtomicLongArray(STAMPS);
    private final EntryLocationIndexStats stats;
    private boolean isCompacting;

    public EntryLocationIndex(ServerConfiguration conf, KeyValueStorageFactory storageFactory, String basePath,
            StatsLogger stats) throws IOException {
        locationsDb = storageFactory.newKeyValueStorage(basePath, "locations", DbConfigType.EntryLocation, conf);

        // A value <= 0 disables the cache.
        long max = conf.getLong(LAST_ENTRY_CACHE_MAX_SIZE, DEFAULT_LAST_ENTRY_CACHE_MAX_SIZE);
        this.lastEntryCacheEnabled = max > 0;
        this.lastEntryCache = new LastEntryCache(Math.max(max, 1));

        this.stats = new EntryLocationIndexStats(
            stats,
            () -> {
                try {
                    return locationsDb.count();
                } catch (IOException e) {
                    return -1L;
                }
            });
    }

    @Override
    public void close() throws IOException {
        locationsDb.close();
    }

    public long getLocation(long ledgerId, long entryId) throws IOException {
        LongPairWrapper key = LongPairWrapper.get(ledgerId, entryId);
        LongWrapper value = LongWrapper.get();

        long startTimeNanos = MathUtils.nowInNano();
        boolean operationSuccess = false;
        try {
            if (locationsDb.get(key.array, value.array) < 0) {
                log.debug()
                        .attr("ledgerId", ledgerId)
                        .attr("entryId", entryId)
                        .log("Entry not found in db index");
                return 0;
            }
            operationSuccess = true;
            return value.getValue();
        } finally {
            key.recycle();
            value.recycle();
            if (operationSuccess) {
                stats.getLookupEntryLocationStats()
                        .registerSuccessfulEvent(MathUtils.elapsedNanos(startTimeNanos), TimeUnit.NANOSECONDS);
            } else {
                stats.getLookupEntryLocationStats()
                        .registerFailedEvent(MathUtils.elapsedNanos(startTimeNanos), TimeUnit.NANOSECONDS);
            }
        }
    }

    public long getLastEntryInLedger(long ledgerId) throws IOException {
        if (deletedLedgers.contains(ledgerId)) {
            // Ledger already deleted
            log.debug().attr("ledgerId", ledgerId).log("Ledger already deleted in db");
            /**
             * when Ledger already deleted,
             * throw Bookie.NoEntryException same like  the method
             * {@link EntryLocationIndex.getLastEntryInLedgerInternal} solving ledgerId is not found.
             * */
            throw new Bookie.NoEntryException(ledgerId, -1);
        }
        return getLastEntryInLedgerInternal(ledgerId);
    }

    private long getLastEntryInLedgerInternal(long ledgerId) throws IOException {
        // Check in-memory cache first to avoid expensive getFloor() calls.
        // ConcurrentLongLongHashMap.get() returns -1 if not found.
        long cachedLastEntry = lastEntryCacheEnabled ? lastEntryCache.get(ledgerId) : -1;
        if (cachedLastEntry >= 0) {
            log.debug()
                .attr("ledgerId", ledgerId)
                .attr("cacheLastEntry", cachedLastEntry)
                .log("Found last entry");
            stats.getLastEntryCacheHits().inc();
            return cachedLastEntry;
        }

        stats.getLastEntryCacheMisses().inc();
        // Remember the epoch *before* reading RocksDB: if the cache is cleared or the ledger evicted while
        // we read, the value we read may be older than what a writer published and then lost to the clear.
        long stampBeforeRead = writeStamps.get(stripe(ledgerId));
        LongPairWrapper maxEntryId = LongPairWrapper.get(ledgerId, Long.MAX_VALUE);

        long startTimeNanos = MathUtils.nowInNano();
        // Search the last entry in storage
        Entry<byte[], byte[]> entry = locationsDb.getFloor(maxEntryId.array);
        if (entry != null) {
            stats.getGetLastEntryInLedgerStats()
                    .registerSuccessfulEvent(MathUtils.elapsedNanos(startTimeNanos), TimeUnit.NANOSECONDS);
        } else {
            stats.getGetLastEntryInLedgerStats()
                    .registerFailedEvent(MathUtils.elapsedNanos(startTimeNanos), TimeUnit.NANOSECONDS);
        }
        maxEntryId.recycle();

        if (entry == null) {
            throw new Bookie.NoEntryException(ledgerId, -1);
        } else {
            long foundLedgerId = ArrayUtil.getLong(entry.getKey(), 0);
            long lastEntryId = ArrayUtil.getLong(entry.getKey(), 8);

            if (foundLedgerId == ledgerId) {
                log.debug()
                        .attr("ledgerId", ledgerId)
                        .attr("lastEntryId", lastEntryId)
                        .log("Found last page in storage db for ledger");
                cacheLastEntryFromRead(ledgerId, lastEntryId, stampBeforeRead);
                return lastEntryId;
            } else {
                throw new Bookie.NoEntryException(ledgerId, -1);
            }
        }
    }

    private static int stripe(long ledgerId) {
        return (int) ((ledgerId * 0x9E3779B97F4A7C15L) >>> 54);
    }

    /** Publish a value read from RocksDB, then verify nobody wrote/deleted the ledger meanwhile. */
    private void cacheLastEntryFromRead(long ledgerId, long lastEntryId, long stampBeforeRead) {
        if (!lastEntryCacheEnabled || lastEntryId < 0 || deletedLedgers.contains(ledgerId)) {
            return;
        }
        lastEntryCache.putIfNewer(ledgerId, lastEntryId);
        if (writeStamps.get(stripe(ledgerId)) != stampBeforeRead || deletedLedgers.contains(ledgerId)) {
            lastEntryCache.remove(ledgerId);
        }
    }

    /** Publish a value that has been flushed to RocksDB. */
    private void cacheLastEntryFromWrite(long ledgerId, long entryId) {
        if (!lastEntryCacheEnabled || entryId < 0) {
            return;
        }
        writeStamps.incrementAndGet(stripe(ledgerId));
        if (deletedLedgers.contains(ledgerId)) {
            return;
        }
        lastEntryCache.putIfNewer(ledgerId, entryId);
        if (deletedLedgers.contains(ledgerId)) {
            lastEntryCache.remove(ledgerId);
        }
    }

    /**
     * Batch that records the highest entry id written per ledger and publishes it to the last-entry cache
     * only after the batch has been flushed, so the cache never runs ahead of what RocksDB can return.
     */
    private final class TrackingBatch implements Batch {
        private final Batch delegate;
        private final Map<Long, Long> pendingLastEntries = new HashMap<>();

        private TrackingBatch(Batch delegate) {
            this.delegate = delegate;
        }

        private void track(long ledgerId, long entryId) {
            pendingLastEntries.merge(ledgerId, entryId, Math::max);
        }

        @Override
        public void put(byte[] key, byte[] value) throws IOException {
            delegate.put(key, value);
        }

        @Override
        public void remove(byte[] key) throws IOException {
            delegate.remove(key);
        }

        @Override
        public void deleteRange(byte[] beginKey, byte[] endKey) throws IOException {
            delegate.deleteRange(beginKey, endKey);
        }

        @Override
        public void clear() {
            delegate.clear();
            pendingLastEntries.clear();
        }

        @Override
        public void flush() throws IOException {
            delegate.flush();
            pendingLastEntries.forEach(EntryLocationIndex.this::cacheLastEntryFromWrite);
            pendingLastEntries.clear();
        }

        @Override
        public int batchCount() {
            return delegate.batchCount();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    public void addLocation(long ledgerId, long entryId, long location) throws IOException {
        try (Batch batch = newBatch()) {
            addLocation(batch, ledgerId, entryId, location);
            batch.flush();
        }
    }

    public Batch newBatch() {
        return new TrackingBatch(locationsDb.newBatch());
    }

    public void addLocation(Batch batch, long ledgerId, long entryId, long location) throws IOException {
        LongPairWrapper key = LongPairWrapper.get(ledgerId, entryId);
        LongWrapper value = LongWrapper.get(location);

        log.debug()
                .attr("ledgerId", ledgerId)
                .attr("entryId", entryId)
                .attr("location", location)
                .log("Add location");

        try {
            batch.put(key.array, value.array);
        } finally {
            key.recycle();
            value.recycle();
        }

        // The cache is updated when the batch is flushed (see TrackingBatch). A batch that did not come from
        // newBatch() can't tell us when it is flushed, so just drop the ledger from the cache.
        if (batch instanceof TrackingBatch) {
            ((TrackingBatch) batch).track(ledgerId, entryId);
        } else if (lastEntryCacheEnabled) {
            writeStamps.incrementAndGet(stripe(ledgerId));
            lastEntryCache.remove(ledgerId);
        }
    }

    public void updateLocations(Iterable<EntryLocation> newLocations) throws IOException {
        log.debug(e -> e.attr("count", Iterables.size(newLocations)).log("Update locations"));

        try (Batch batch = newBatch()) {
            // Update all the ledger index pages with the new locations
            for (EntryLocation e : newLocations) {
                log.debug()
                        .attr("ledgerId", e.ledger)
                        .attr("entryId", e.entry)
                        .log("Update location");

                addLocation(batch, e.ledger, e.entry, e.location);
            }
            batch.flush();
        }
    }

    public void delete(long ledgerId) throws IOException {
        // We need to find all the LedgerIndexPage records belonging to one specific
        // ledgers.
        // Ordering: deletedLedgers.add() must precede the cache removal. Readers and writers re-check
        // deletedLedgers after publishing and undo their insert, so nothing can re-cache this ledger.
        // The row deletion itself happens later in removeOffsetFromDeletedLedgers, which removes the
        // cache entry again before the ledger leaves deletedLedgers.
        deletedLedgers.add(ledgerId);
        if (lastEntryCacheEnabled) {
            lastEntryCache.remove(ledgerId);
        }
    }

    public String getEntryLocationDBPath() {
        return locationsDb.getDBPath();
    }

    public void compact() throws IOException {
        try {
            isCompacting = true;
            locationsDb.compact();
        } finally {
            isCompacting = false;
        }
    }

    public boolean isCompacting() {
        return isCompacting;
    }

    public void removeOffsetFromDeletedLedgers() throws IOException {
        Set<Long> ledgersToDelete = deletedLedgers.items();

        if (ledgersToDelete.isEmpty()) {
            return;
        }

        LongPairWrapper firstKeyWrapper = LongPairWrapper.get(-1, -1);
        LongPairWrapper lastKeyWrapper = LongPairWrapper.get(-1, -1);

        log.info().attr("ledgers", ledgersToDelete).log("Deleting indexes for ledgers");
        long startTime = System.nanoTime();

        try (Batch batch = locationsDb.newBatch()) {
            for (long ledgerId : ledgersToDelete) {
                log.debug().attr("ledgerId", ledgerId).log("Deleting indexes from ledger");

                firstKeyWrapper.set(ledgerId, 0);
                lastKeyWrapper.set(ledgerId, Long.MAX_VALUE);

                batch.deleteRange(firstKeyWrapper.array, lastKeyWrapper.array);
            }

            batch.flush();
            if (lastEntryCacheEnabled) {
                // Rows are gone: make sure no cached last entry survives once the ledger leaves deletedLedgers.
                for (long ledgerId : ledgersToDelete) {
                    lastEntryCache.remove(ledgerId);
                }
            }
            for (long ledgerId : ledgersToDelete) {
                deletedLedgers.remove(ledgerId);
            }
        } finally {
            firstKeyWrapper.recycle();
            lastKeyWrapper.recycle();
        }

        log.info().attr("count", ledgersToDelete.size())
                .attr("durationSeconds", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime) / 1000.0)
                .log("Deleted indexes from ledgers");
    }

}
