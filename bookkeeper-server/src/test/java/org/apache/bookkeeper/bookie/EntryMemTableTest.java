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
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.bookkeeper.bookie;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.PrimitiveIterator.OfLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.bookie.Bookie.NoLedgerException;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Test the EntryMemTable class.
 */
@Slf4j
public class EntryMemTableTest implements CacheCallback, SkipListFlusher, CheckpointSource {

    private EntryMemTable memTable;
    private final Random random = new Random();
    private TestCheckPoint curCheckpoint = new TestCheckPoint(0, 0);

    public static Stream<Class<? extends EntryMemTable>> memTableClass() {
        return Stream.of(EntryMemTable.class, EntryMemTableWithParallelFlusher.class);
    }

    @Override
    public Checkpoint newCheckpoint() {
        return curCheckpoint;
    }

    @Override
    public void checkpointComplete(Checkpoint checkpoint, boolean compact)
            throws IOException {
    }

    private void setUp(Class<? extends EntryMemTable> entryMemTableClass) {
        setUp(entryMemTableClass, TestBKConfiguration.newServerConfiguration());
    }

    private void setUp(Class<? extends EntryMemTable> entryMemTableClass, ServerConfiguration conf) {
        if (entryMemTableClass.equals(EntryMemTableWithParallelFlusher.class)) {
            this.memTable = new EntryMemTableWithParallelFlusher(conf, this, NullStatsLogger.INSTANCE);
        } else {
            this.memTable = new EntryMemTable(conf, this, NullStatsLogger.INSTANCE);
        }
    }

    @AfterEach
    public void cleanup() throws Exception {
        if (this.memTable != null) {
            this.memTable.close();
        }
    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testLogMark(Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass);
        LogMark mark = new LogMark();
        assertTrue(mark.compare(new LogMark()) == 0);
        assertTrue(mark.compare(LogMark.MAX_VALUE) < 0);
        mark.setLogMark(3, 11);
        byte[] data = new byte[16];
        ByteBuffer buf = ByteBuffer.wrap(data);
        mark.writeLogMark(buf);
        buf.flip();
        LogMark mark1 = new LogMark(9, 13);
        assertTrue(mark1.compare(mark) > 0);
        mark1.readLogMark(buf);
        assertTrue(mark1.compare(mark) == 0);
    }

    /**
     * Basic put/get.
     * @throws IOException
     * */
    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testBasicOps(Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass);
        long ledgerId = 1;
        long entryId = 1;
        byte[] data = new byte[10];
        random.nextBytes(data);
        ByteBuffer buf = ByteBuffer.wrap(data);
        memTable.addEntry(ledgerId, entryId, buf, this);
        buf.rewind();
        EntryKeyValue kv = memTable.getEntry(ledgerId, entryId);
        assertTrue(kv.getLedgerId() == ledgerId);
        assertTrue(kv.getEntryId() == entryId);
        assertTrue(kv.getValueAsByteBuffer().nioBuffer().equals(buf));
        memTable.flush(this);
    }

    @Override
    public void onSizeLimitReached(Checkpoint cp) throws IOException {
        // No-op
    }

    public void process(long ledgerId, long entryId, ByteBuf entry)
            throws IOException {
        // No-op
    }

    /**
     * Test read/write across snapshot.
     * @throws IOException
     */
    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testScanAcrossSnapshot(Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass);
        byte[] data = new byte[10];
        List<EntryKeyValue> keyValues = new ArrayList<EntryKeyValue>();
        for (long entryId = 1; entryId < 100; entryId++) {
            for (long ledgerId = 1; ledgerId < 3; ledgerId++) {
                random.nextBytes(data);
                memTable.addEntry(ledgerId, entryId, ByteBuffer.wrap(data), this);
                keyValues.add(memTable.getEntry(ledgerId, entryId));
                if (random.nextInt(16) == 0) {
                    memTable.snapshot();
                }
            }
        }

        for (EntryKeyValue kv : keyValues) {
            assertTrue(memTable.getEntry(kv.getLedgerId(), kv.getEntryId()).equals(kv));
        }
        memTable.flush(this, Checkpoint.MAX);
    }

    private class KVFLusher implements SkipListFlusher {
        final Set<EntryKeyValue> keyValues;

        KVFLusher(final Set<EntryKeyValue> keyValues) {
            this.keyValues = keyValues;
        }

        @Override
        public void process(long ledgerId, long entryId, ByteBuf entry) throws IOException {
            assertTrue(keyValues.add(new EntryKeyValue(ledgerId, entryId, entry.array())),
                    ledgerId + ":" + entryId + " is duplicate in store!");
        }
    }

    private class NoLedgerFLusher implements SkipListFlusher {
        @Override
        public void process(long ledgerId, long entryId, ByteBuf entry) throws IOException {
            throw new NoLedgerException(ledgerId);
        }
    }

    /**
     * Test flush w/ logMark parameter.
     * @throws IOException
     */
    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testFlushLogMark(Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass);
        Set<EntryKeyValue> flushedKVs = Collections.newSetFromMap(new ConcurrentHashMap<EntryKeyValue, Boolean>());
        KVFLusher flusher = new KVFLusher(flushedKVs);

        curCheckpoint.setCheckPoint(2, 2);

        byte[] data = new byte[10];
        long ledgerId = 100;
        for (long entryId = 1; entryId < 100; entryId++) {
            random.nextBytes(data);
            memTable.addEntry(ledgerId, entryId, ByteBuffer.wrap(data), this);
        }

        assertNull(memTable.snapshot(new TestCheckPoint(1, 1)));
        assertNotNull(memTable.snapshot(new TestCheckPoint(3, 3)));

        assertTrue(0 < memTable.flush(flusher));
        assertTrue(0 == memTable.flush(flusher));

        curCheckpoint.setCheckPoint(4, 4);

        random.nextBytes(data);
        memTable.addEntry(ledgerId, 101, ByteBuffer.wrap(data), this);
        assertTrue(0 == memTable.flush(flusher));

        assertTrue(0 == memTable.flush(flusher, new TestCheckPoint(3, 3)));
        assertTrue(0 < memTable.flush(flusher, new TestCheckPoint(4, 5)));
    }

    /**
     * Test snapshot/flush interaction.
     * @throws IOException
     */
    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testFlushSnapshot(Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass);
        HashSet<EntryKeyValue> keyValues = new HashSet<EntryKeyValue>();
        Set<EntryKeyValue> flushedKVs = Collections.newSetFromMap(new ConcurrentHashMap<EntryKeyValue, Boolean>());
        KVFLusher flusher = new KVFLusher(flushedKVs);

        byte[] data = new byte[10];
        for (long entryId = 1; entryId < 100; entryId++) {
            for (long ledgerId = 1; ledgerId < 100; ledgerId++) {
                random.nextBytes(data);
                assertTrue(memTable.addEntry(ledgerId, entryId, ByteBuffer.wrap(data), this) != 0,
                        ledgerId + ":" + entryId + " is duplicate in mem-table!");
                assertTrue(keyValues.add(memTable.getEntry(ledgerId, entryId)),
                        ledgerId + ":" + entryId + " is duplicate in hash-set!");
                if (random.nextInt(16) == 0) {
                    if (null != memTable.snapshot()) {
                        if (random.nextInt(2) == 0) {
                            memTable.flush(flusher);
                        }
                    }
                }
            }
        }

        memTable.flush(flusher, Checkpoint.MAX);
        for (EntryKeyValue kv : keyValues) {
            assertTrue(flushedKVs.contains(kv), "kv " + kv.toString() + " was not flushed!");
        }
    }

    /**
     * Test NoLedger exception/flush interaction.
     * @throws IOException
     */
    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testNoLedgerException(Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass);
        NoLedgerFLusher flusher = new NoLedgerFLusher();

        byte[] data = new byte[10];
        for (long entryId = 1; entryId < 100; entryId++) {
            for (long ledgerId = 1; ledgerId < 100; ledgerId++) {
                random.nextBytes(data);
                if (random.nextInt(16) == 0) {
                    if (null != memTable.snapshot()) {
                        memTable.flush(flusher);
                    }
                }
            }
        }

        memTable.flush(flusher, Checkpoint.MAX);
    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testEntryLogWriteFailurePreservesExceptionType(Class<? extends EntryMemTable> entryMemTableClass)
            throws Exception {
        setUp(entryMemTableClass);
        memTable.addEntry(1L, 1L, ByteBuffer.wrap(new byte[10]), this);
        assertNotNull(memTable.snapshot());

        EntryLogWriteException expected = new EntryLogWriteException(
                "entry log flush failed", new IOException("injected"));
        try {
            memTable.flush((ledgerId, entryId, entry) -> {
                throw expected;
            }, Checkpoint.MAX);
            fail("Expected entry log write failure");
        } catch (EntryLogWriteException actual) {
            assertSame(expected, actual);
        }
    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testFatalFailureRejectsNewEntriesBeforeSnapshotOrCallback(
            Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass, TestBKConfiguration.newServerConfiguration().setSkipListSizeLimit(10));
        memTable.addEntry(1L, 1L, ByteBuffer.wrap(new byte[10]), this);
        EntryMemTable.EntrySkipList originalMap = memTable.kvmap;
        EntryLogWriteException expected = new EntryLogWriteException("first fatal failure", new IOException());
        memTable.recordFatalEntryLogWriteFailure(expected);
        memTable.recordFatalEntryLogWriteFailure(
                new EntryLogWriteException("later fatal failure", new IOException()));

        ByteBuffer entry = ByteBuffer.wrap(new byte[10]);
        try {
            memTable.addEntry(1L, 2L, entry, cp -> fail("Terminal failure must reject before the callback"));
            fail("Expected the first terminal failure");
        } catch (EntryLogWriteException actual) {
            assertSame(expected, actual);
        }
        assertSame(originalMap, memTable.kvmap);
        assertTrue(memTable.snapshot.isEmpty());
        assertEquals(0, entry.position());
        assertEquals(10, memTable.skipListSemaphore.availablePermits());

        // Even a successful retry must not make the memtable accept new entries again.
        memTable.flush(this, Checkpoint.MAX);
        assertEquals(20, memTable.skipListSemaphore.availablePermits());
        try {
            memTable.addEntry(1L, 2L, entry, this);
            fail("Expected the terminal failure after a successful flush");
        } catch (EntryLogWriteException actual) {
            assertSame(expected, actual);
        }
        assertEquals(20, memTable.skipListSemaphore.availablePermits());
    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testFatalFlushFailureUnblocksThrottledWriters(Class<? extends EntryMemTable> entryMemTableClass)
            throws Exception {
        setUp(entryMemTableClass, TestBKConfiguration.newServerConfiguration().setSkipListSizeLimit(10));
        fillMemTableAndSnapshot();
        AtomicBoolean firstInterrupted = new AtomicBoolean();
        AtomicBoolean secondInterrupted = new AtomicBoolean();
        FutureTask<Long> firstAdd = newAddEntryTask(3L, firstInterrupted);
        FutureTask<Long> secondAdd = newAddEntryTask(4L, secondInterrupted);
        Thread firstWriter = new Thread(() -> {
            Thread.currentThread().interrupt();
            firstAdd.run();
        });
        Thread secondWriter = new Thread(secondAdd);
        firstWriter.setDaemon(true);
        secondWriter.setDaemon(true);
        EntryLogWriteException expected = new EntryLogWriteException("fatal flush failure", new IOException());
        try {
            firstWriter.start();
            secondWriter.start();
            await().atMost(5, TimeUnit.SECONDS).until(() -> memTable.skipListSemaphore.getQueueLength() == 2);
            secondWriter.interrupt();

            try {
                memTable.flush((ledgerId, entryId, entry) -> {
                    throw expected;
                });
                fail("Expected a terminal flush failure");
            } catch (EntryLogWriteException actual) {
                assertSame(expected, actual);
            }

            assertAddEntryFailed(firstAdd, expected);
            assertAddEntryFailed(secondAdd, expected);
            assertTrue(firstInterrupted.get());
            assertTrue(secondInterrupted.get());
            assertEquals(0, memTable.skipListSemaphore.availablePermits());
            assertEquals(1, memTable.snapshot.size());
            assertEquals(1, memTable.kvmap.size());
            assertNull(memTable.getEntry(1L, 3L));
            assertNull(memTable.getEntry(1L, 4L));
        } finally {
            memTable.recordFatalEntryLogWriteFailure(expected);
            finishWriter(firstWriter);
            finishWriter(secondWriter);
        }
    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testFatalFailureAfterPermitAcquisitionReturnsPermits(Class<? extends EntryMemTable> entryMemTableClass)
            throws Exception {
        setUp(entryMemTableClass);
        final int initialPermits = memTable.skipListSemaphore.availablePermits();
        AtomicBoolean interrupted = new AtomicBoolean();
        FutureTask<Long> add = newAddEntryTask(1L, interrupted);
        Thread writer = new Thread(add);
        writer.setDaemon(true);
        EntryLogWriteException expected = new EntryLogWriteException("fatal insertion failure", new IOException());
        try {
            memTable.lock.writeLock().lock();
            try {
                writer.start();
                await().atMost(5, TimeUnit.SECONDS).until(() -> memTable.lock.hasQueuedThread(writer));
                assertEquals(initialPermits - 10, memTable.skipListSemaphore.availablePermits());
                memTable.recordFatalEntryLogWriteFailure(expected);
            } finally {
                memTable.lock.writeLock().unlock();
            }

            assertAddEntryFailed(add, expected);
            assertEquals(initialPermits, memTable.skipListSemaphore.availablePermits());
            assertTrue(memTable.isEmpty());
            assertFalse(interrupted.get());
        } finally {
            memTable.recordFatalEntryLogWriteFailure(expected);
            finishWriter(writer);
        }
    }

    @Test
    public void testParallelFatalFailureRejectsWritesBeforeOtherFlushesComplete() throws Exception {
        setUp(EntryMemTableWithParallelFlusher.class, TestBKConfiguration.newServerConfiguration()
                .setSkipListSizeLimit(20).setNumOfMemtableFlushThreads(2));
        memTable.addEntry(1L, 1L, ByteBuffer.wrap(new byte[10]), this);
        memTable.addEntry(2L, 1L, ByteBuffer.wrap(new byte[10]), this);
        assertNotNull(memTable.snapshot());
        memTable.addEntry(3L, 1L, ByteBuffer.wrap(new byte[20]), this);
        assertEquals(0, memTable.skipListSemaphore.availablePermits());

        EntryLogWriteException expected = new EntryLogWriteException("fatal parallel flush failure", new IOException());
        CountDownLatch slowFlushStarted = new CountDownLatch(1);
        CountDownLatch releaseSlowFlush = new CountDownLatch(1);
        FutureTask<Long> flush = new FutureTask<>(() -> memTable.flush((ledgerId, entryId, entry) -> {
            try {
                if (ledgerId == 1L) {
                    assertTrue(slowFlushStarted.await(5, TimeUnit.SECONDS));
                    throw new IOException("wrapped fatal parallel flush failure", expected);
                }
                slowFlushStarted.countDown();
                releaseSlowFlush.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }));
        Thread flusher = new Thread(flush);
        flusher.setDaemon(true);
        FutureTask<Long> add = newAddEntryTask(2L, new AtomicBoolean());
        Thread writer = new Thread(add);
        writer.setDaemon(true);
        try {
            writer.start();
            await().atMost(5, TimeUnit.SECONDS).until(() -> memTable.skipListSemaphore.hasQueuedThreads());
            flusher.start();
            assertTrue(slowFlushStarted.await(5, TimeUnit.SECONDS));

            assertAddEntryFailed(add, expected);
            assertFalse(flush.isDone(), "The other ledger must still be flushing");
            ByteBuffer entry = ByteBuffer.wrap(new byte[10]);
            try {
                memTable.addEntry(3L, 2L, entry, cp -> fail("Terminal failure must reject before the callback"));
                fail("Expected the terminal failure while another ledger is still flushing");
            } catch (EntryLogWriteException actual) {
                assertSame(expected, actual);
            }
            assertEquals(0, entry.position());
            assertEquals(0, memTable.skipListSemaphore.availablePermits());
            assertEquals(2, memTable.snapshot.size());
            assertEquals(1, memTable.kvmap.size());
            assertNull(memTable.getEntry(1L, 2L));
            assertNull(memTable.getEntry(3L, 2L));

            releaseSlowFlush.countDown();
            try {
                flush.get(5, TimeUnit.SECONDS);
                fail("Expected the terminal parallel flush failure");
            } catch (ExecutionException actual) {
                assertSame(expected, actual.getCause());
            }
            assertEquals(0, memTable.skipListSemaphore.availablePermits());
            assertEquals(2, memTable.snapshot.size());
        } finally {
            releaseSlowFlush.countDown();
            memTable.recordFatalEntryLogWriteFailure(expected);
            finishWriter(writer);
            finishWriter(flusher);
        }
    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testOrdinaryFlushFailureAllowsRetryAndPreservesInterrupt(
            Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass, TestBKConfiguration.newServerConfiguration().setSkipListSizeLimit(10));
        fillMemTableAndSnapshot();
        AtomicBoolean interrupted = new AtomicBoolean();
        FutureTask<Long> add = newAddEntryTask(3L, interrupted);
        Thread writer = new Thread(() -> {
            Thread.currentThread().interrupt();
            add.run();
        });
        writer.setDaemon(true);
        try {
            writer.start();
            await().atMost(5, TimeUnit.SECONDS).until(() -> memTable.skipListSemaphore.hasQueuedThreads());
            IOException expected = new IOException("retryable flush failure");
            try {
                memTable.flush((ledgerId, entryId, entry) -> {
                    throw expected;
                }, Checkpoint.MAX);
                fail("Expected a retryable flush failure");
            } catch (IOException actual) {
                assertFalse(actual instanceof EntryLogWriteException);
            }
            memTable.checkForFatalEntryLogWriteFailure();
            assertEquals(0, memTable.skipListSemaphore.availablePermits());
            assertFalse(add.isDone());
            assertEquals(1, memTable.snapshot.size());

            memTable.flush(this);
            assertEquals(Long.valueOf(10), add.get(5, TimeUnit.SECONDS));
            assertTrue(interrupted.get());
            assertEquals(0, memTable.skipListSemaphore.availablePermits());
            assertNotNull(memTable.getEntry(1L, 3L));
            memTable.flush(this, Checkpoint.MAX);
            assertEquals(20, memTable.skipListSemaphore.availablePermits());
        } finally {
            memTable.recordFatalEntryLogWriteFailure(
                    new EntryLogWriteException("test cleanup", new IOException()));
            finishWriter(writer);
        }
    }

    private void fillMemTableAndSnapshot() throws IOException {
        memTable.addEntry(1L, 1L, ByteBuffer.wrap(new byte[10]), this);
        assertNotNull(memTable.snapshot());
        memTable.addEntry(1L, 2L, ByteBuffer.wrap(new byte[10]), this);
        assertEquals(0, memTable.skipListSemaphore.availablePermits());
    }

    private FutureTask<Long> newAddEntryTask(long entryId, AtomicBoolean interrupted) {
        return new FutureTask<>(() -> {
            try {
                return memTable.addEntry(1L, entryId, ByteBuffer.wrap(new byte[10]), this);
            } finally {
                interrupted.set(Thread.currentThread().isInterrupted());
            }
        });
    }

    private static void assertAddEntryFailed(FutureTask<Long> add, EntryLogWriteException expected) throws Exception {
        try {
            add.get(5, TimeUnit.SECONDS);
            fail("Expected the throttled add to fail");
        } catch (ExecutionException actual) {
            assertSame(expected, actual.getCause());
        }
    }

    private void finishWriter(Thread writer) throws InterruptedException {
        writer.join(1000);
        if (writer.isAlive()) {
            // Let a broken implementation exit too, without leaking a waiting test thread.
            memTable.skipListSemaphore.release(10);
            writer.join(5000);
        }
        assertFalse(writer.isAlive(), "Writer must stop");
    }

    @Test
    public void testFlushFailsWhenParallelFlushExecutorIsClosed() throws Exception {
        setUp(EntryMemTableWithParallelFlusher.class);
        memTable.addEntry(1L, 1L, ByteBuffer.wrap(new byte[10]), this);
        memTable.snapshot();
        memTable.close();
        try {
            memTable.flush(this, Checkpoint.MAX);
            fail("Expected flush to fail after the parallel executor is closed");
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains("Failed to complete the flushSnapshotByParallelizing"));
        }
    }

    @Test
    public void testParallelFlushErrorPreservesSnapshot() throws Exception {
        setUp(EntryMemTableWithParallelFlusher.class);
        memTable.addEntry(1L, 1L, ByteBuffer.wrap(new byte[10]), this);
        memTable.snapshot();

        try {
            memTable.flush((ledgerId, entryId, entry) -> {
                throw new AssertionError("injected worker error");
            }, Checkpoint.MAX);
            fail("Expected parallel flush to fail when a worker throws Error");
        } catch (IOException expected) {
            // The failed snapshot must remain available for a later retry.
            assertFalse(memTable.snapshot.isEmpty());
        }
    }

    private static class TestCheckPoint implements Checkpoint {

        LogMark mark;

        public TestCheckPoint(long fid, long fpos) {
            mark = new LogMark(fid, fpos);
        }

        private void setCheckPoint(long fid, long fpos) {
            mark.setLogMark(fid, fpos);
        }

        @Override
        public int compareTo(Checkpoint o) {
            if (Checkpoint.MAX == o) {
                return -1;
            }
            return mark.compare(((TestCheckPoint) o).mark);
        }

    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testGetListOfEntriesOfLedger(Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass);
        Set<EntryKeyValue> flushedKVs = Collections.newSetFromMap(new ConcurrentHashMap<EntryKeyValue, Boolean>());
        KVFLusher flusher = new KVFLusher(flushedKVs);
        int numofEntries = 100;
        int numOfLedgers = 5;
        byte[] data = new byte[10];
        for (long entryId = 1; entryId <= numofEntries; entryId++) {
            for (long ledgerId = 1; ledgerId <= numOfLedgers; ledgerId++) {
                random.nextBytes(data);
                assertTrue(memTable.addEntry(ledgerId, entryId, ByteBuffer.wrap(data), this) != 0,
                        ledgerId + ":" + entryId + " is duplicate in mem-table!");
            }
        }
        for (long ledgerId = 1; ledgerId <= numOfLedgers; ledgerId++) {
            OfLong entriesItr = memTable.getListOfEntriesOfLedger((random.nextInt((int) ledgerId) + 1));
            ArrayList<Long> listOfEntries = new ArrayList<Long>();
            Consumer<Long> addMethod = listOfEntries::add;
            entriesItr.forEachRemaining(addMethod);
            assertEquals(numofEntries, listOfEntries.size(), "Number of Entries");
            for (int i = 0; i < numofEntries; i++) {
                assertEquals(Long.valueOf(i + 1), listOfEntries.get(i), "listOfEntries should be sorted");
            }
        }
        assertTrue(memTable.snapshot.isEmpty(), "Snapshot is expected to be empty since snapshot is not done");
        assertTrue(memTable.snapshot() != null, "Take snapshot and returned checkpoint should not be empty");
        assertFalse(memTable.snapshot.isEmpty(), "After taking snapshot, snapshot should not be empty ");
        for (long ledgerId = 1; ledgerId <= numOfLedgers; ledgerId++) {
            OfLong entriesItr = memTable.getListOfEntriesOfLedger((random.nextInt((int) ledgerId) + 1));
            ArrayList<Long> listOfEntries = new ArrayList<Long>();
            Consumer<Long> addMethod = listOfEntries::add;
            entriesItr.forEachRemaining(addMethod);
            assertEquals(numofEntries, listOfEntries.size(),
                    "Number of Entries should be the same even after taking snapshot");
            for (int i = 0; i < numofEntries; i++) {
                assertEquals(Long.valueOf(i + 1), listOfEntries.get(i), "listOfEntries should be sorted");
            }
        }

        memTable.flush(flusher);
        for (long ledgerId = 1; ledgerId <= numOfLedgers; ledgerId++) {
            OfLong entriesItr = memTable.getListOfEntriesOfLedger((random.nextInt((int) ledgerId) + 1));
            assertFalse(entriesItr.hasNext(), "After flushing there shouldn't be entries in memtable");
        }
    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testGetListOfEntriesOfLedgerFromBothKVMapAndSnapshot(Class<? extends EntryMemTable> entryMemTableClass)
            throws Exception {
        setUp(entryMemTableClass);
        int numofEntries = 100;
        int newNumOfEntries = 200;
        int numOfLedgers = 5;
        byte[] data = new byte[10];
        for (long entryId = 1; entryId <= numofEntries; entryId++) {
            for (long ledgerId = 1; ledgerId <= numOfLedgers; ledgerId++) {
                random.nextBytes(data);
                assertTrue(memTable.addEntry(ledgerId, entryId, ByteBuffer.wrap(data), this) != 0,
                        ledgerId + ":" + entryId + " is duplicate in mem-table!");
            }
        }

        assertTrue(memTable.snapshot.isEmpty(), "Snapshot is expected to be empty since snapshot is not done");
        assertTrue(memTable.snapshot() != null, "Take snapshot and returned checkpoint should not be empty");
        assertFalse(memTable.snapshot.isEmpty(), "After taking snapshot, snapshot should not be empty ");

        for (long entryId = numofEntries + 1; entryId <= newNumOfEntries; entryId++) {
            for (long ledgerId = 1; ledgerId <= numOfLedgers; ledgerId++) {
                random.nextBytes(data);
                assertTrue(memTable.addEntry(ledgerId, entryId, ByteBuffer.wrap(data), this) != 0,
                        ledgerId + ":" + entryId + " is duplicate in mem-table!");
            }
        }

        for (long ledgerId = 1; ledgerId <= numOfLedgers; ledgerId++) {
            OfLong entriesItr = memTable.getListOfEntriesOfLedger((random.nextInt((int) ledgerId) + 1));
            ArrayList<Long> listOfEntries = new ArrayList<Long>();
            Consumer<Long> addMethod = listOfEntries::add;
            entriesItr.forEachRemaining(addMethod);
            assertEquals(newNumOfEntries, listOfEntries.size(), "Number of Entries should be the same");
            for (int i = 0; i < newNumOfEntries; i++) {
                assertEquals(Long.valueOf(i + 1), listOfEntries.get(i), "listOfEntries should be sorted");
            }
        }
    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testGetListOfEntriesOfLedgerWhileAddingConcurrently(Class<? extends EntryMemTable> entryMemTableClass)
            throws Exception {
        setUp(entryMemTableClass);
        final int numofEntries = 100;
        final int newNumOfEntries = 200;
        final int concurrentAddOfEntries = 300;
        long ledgerId = 5;
        byte[] data = new byte[10];
        for (long entryId = 1; entryId <= numofEntries; entryId++) {
            random.nextBytes(data);
            assertTrue(memTable.addEntry(ledgerId, entryId, ByteBuffer.wrap(data), this) != 0,
                    ledgerId + ":" + entryId + " is duplicate in mem-table!");
        }

        assertTrue(memTable.snapshot.isEmpty(), "Snapshot is expected to be empty since snapshot is not done");
        assertTrue(memTable.snapshot() != null, "Take snapshot and returned checkpoint should not be empty");
        assertFalse(memTable.snapshot.isEmpty(), "After taking snapshot, snapshot should not be empty ");

        for (long entryId = numofEntries + 1; entryId <= newNumOfEntries; entryId++) {
            random.nextBytes(data);
            assertTrue(memTable.addEntry(ledgerId, entryId, ByteBuffer.wrap(data), this) != 0,
                    ledgerId + ":" + entryId + " is duplicate in mem-table!");
        }

        AtomicBoolean successfullyAdded = new AtomicBoolean(true);

        Thread threadToAdd = new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    for (long entryId = newNumOfEntries + 1; entryId <= concurrentAddOfEntries; entryId++) {
                        random.nextBytes(data);
                        boolean thisEntryAddedSuccessfully = (memTable.addEntry(ledgerId, entryId,
                                ByteBuffer.wrap(data), EntryMemTableTest.this) != 0);
                        successfullyAdded.set(successfullyAdded.get() && thisEntryAddedSuccessfully);
                        Thread.sleep(10);
                    }
                } catch (IOException e) {
                    log.error("Got Unexpected exception while adding entries");
                    successfullyAdded.set(false);
                } catch (InterruptedException e) {
                    log.error("Got InterruptedException while waiting");
                    successfullyAdded.set(false);
                }
            }
        });
        threadToAdd.start();

        Thread.sleep(200);
        OfLong entriesItr = memTable.getListOfEntriesOfLedger(ledgerId);
        ArrayList<Long> listOfEntries = new ArrayList<Long>();
        while (entriesItr.hasNext()) {
            listOfEntries.add(entriesItr.next());
            Thread.sleep(5);
        }
        threadToAdd.join(5000);
        assertTrue(successfullyAdded.get(), "Entries should be added successfully in the spawned thread");

        for (int i = 0; i < newNumOfEntries; i++) {
            assertEquals(Long.valueOf(i + 1), listOfEntries.get(i), "listOfEntries should be sorted");
        }
    }

    @ParameterizedTest
    @MethodSource("memTableClass")
    public void testAddSameEntries(Class<? extends EntryMemTable> entryMemTableClass) throws Exception {
        setUp(entryMemTableClass);
        final long ledgerId = 1;
        final long entryId = 1;
        final int size = 10;
        final byte[] bytes = new byte[size];
        final int initialPermits = memTable.skipListSemaphore.availablePermits();

        for (int i = 0; i < 5; i++) {
            memTable.addEntry(ledgerId, entryId, ByteBuffer.wrap(bytes), this);
            assertEquals(memTable.kvmap.size(), 1);
            assertEquals(memTable.skipListSemaphore.availablePermits(), initialPermits - size);
        }

        memTable.snapshot(Checkpoint.MAX);
        memTable.flush(this);
        assertEquals(memTable.kvmap.size(), 0);
        assertEquals(memTable.skipListSemaphore.availablePermits(), initialPermits);
    }
}
