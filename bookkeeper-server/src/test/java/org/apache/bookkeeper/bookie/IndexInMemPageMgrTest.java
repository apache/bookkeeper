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
package org.apache.bookkeeper.bookie;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.util.concurrent.Uninterruptibles;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.util.DiskChecker;
import org.apache.bookkeeper.util.SnapshotMap;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests that index pages don't lose or mix up offsets when they are reclaimed while other threads use the cache.
 *
 * <p>The tests stop a thread at the critical point, let a second thread run until it is done or has to wait for the
 * first one, and then resume the first thread.
 */
@Timeout(60)
public class IndexInMemPageMgrTest {

    private static final int ENTRIES_PER_PAGE = 10;
    private static final int PAGE_SIZE = ENTRIES_PER_PAGE * LedgerEntryPage.getIndexEntrySize();

    private static final long LEDGER = 1;
    private static final long OTHER_LEDGER = 2;
    private static final long THIRD_LEDGER = 3;

    @TempDir
    File ledgerDir;

    private final List<FutureTask<Void>> concurrentTasks = new ArrayList<>();
    private IndexPersistenceMgr persistenceMgr;
    private IndexInMemPageMgr pageMgr;
    private Runnable afterPageRead;

    private interface IOTask {
        void run() throws IOException;
    }

    @BeforeEach
    public void setUp() throws Exception {
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(ledgerDir));
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setLedgerDirNames(new String[] {ledgerDir.getPath()});
        conf.setPageLimit(2);
        LedgerDirsManager ledgerDirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()));
        persistenceMgr = new IndexPersistenceMgr(PAGE_SIZE, ENTRIES_PER_PAGE, conf, new SnapshotMap<>(),
                ledgerDirsManager, NullStatsLogger.INSTANCE) {
            @Override
            boolean updatePage(LedgerEntryPage lep) throws IOException {
                boolean isNewPage = super.updatePage(lep);
                Runnable hook = afterPageRead;
                if (null != hook) {
                    afterPageRead = null;
                    hook.run();
                }
                return isNewPage;
            }
        };
        pageMgr = new IndexInMemPageMgr(PAGE_SIZE, ENTRIES_PER_PAGE, conf, persistenceMgr, NullStatsLogger.INSTANCE);
        for (long ledgerId : new long[] {LEDGER, OTHER_LEDGER, THIRD_LEDGER}) {
            persistenceMgr.setMasterKey(ledgerId, "key".getBytes());
        }
    }

    @AfterEach
    public void tearDown() throws Exception {
        persistenceMgr.close();
    }

    /**
     * Run the task in another thread until it is done or has to wait.
     */
    private void runConcurrently(IOTask task) {
        FutureTask<Void> future = new FutureTask<>(() -> {
            task.run();
            return null;
        });
        concurrentTasks.add(future);
        Thread thread = new Thread(future, "concurrent-task");
        thread.setDaemon(true);
        thread.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        // short waits are not caused by the first thread
        int waiting = 0;
        while (!future.isDone() && waiting < 100) {
            assertTrue(System.nanoTime() < deadline, "the concurrent task neither completes nor waits");
            Thread.State state = thread.getState();
            waiting = state == Thread.State.BLOCKED || state == Thread.State.WAITING ? waiting + 1 : 0;
            Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
        }
    }

    private void awaitConcurrentTasks() throws Exception {
        for (FutureTask<Void> task : concurrentTasks) {
            task.get();
        }
    }

    private void reclaimAllPages() throws Exception {
        try (LedgerEntryPage first = pageMgr.getLedgerEntryPage(OTHER_LEDGER, 0);
                LedgerEntryPage second = pageMgr.getLedgerEntryPage(THIRD_LEDGER, 0)) {
            assertNotSame(first, second);
        }
    }

    /**
     * Replace the page table of {@link #LEDGER}.
     */
    @SuppressWarnings("unchecked")
    private void setPageTable(ConcurrentMap<Long, LedgerEntryPage> pageTable) throws Exception {
        ConcurrentMap<Long, ConcurrentMap<Long, LedgerEntryPage>> pages =
                (ConcurrentMap<Long, ConcurrentMap<Long, LedgerEntryPage>>)
                        FieldUtils.readField((Object) pageMgr.pageMapAndList, "pages", true);
        pageTable.putAll(pages.get(LEDGER));
        pages.put(LEDGER, pageTable);
    }

    /**
     * A writer looks up a clean page. Before it marks the page in use, another ledger needs a page.
     */
    @Test
    public void testPageIsNotReclaimedBetweenLookupAndUse() throws Exception {
        pageMgr.putEntryOffset(LEDGER, 0, 100);
        pageMgr.flushOneOrMoreLedgers(true);

        setPageTable(new ConcurrentHashMap<Long, LedgerEntryPage>() {
            private boolean done = false;

            @Override
            public LedgerEntryPage get(Object firstEntry) {
                LedgerEntryPage lep = super.get(firstEntry);
                if (!done) {
                    done = true;
                    runConcurrently(() -> pageMgr.putEntryOffset(OTHER_LEDGER, 5, 205));
                }
                return lep;
            }
        });
        // Only the page of LEDGER can be reclaimed
        try (LedgerEntryPage ignored = pageMgr.getLedgerEntryPage(THIRD_LEDGER, 0)) {
            pageMgr.putEntryOffset(LEDGER, 1, 101);
            awaitConcurrentTasks();
        }

        assertAll(
                () -> assertEquals(0, pageMgr.getEntryOffset(OTHER_LEDGER, 1), "offset of another ledger"),
                () -> assertEquals(205, pageMgr.getEntryOffset(OTHER_LEDGER, 5)),
                () -> assertEquals(100, pageMgr.getEntryOffset(LEDGER, 0)),
                () -> assertEquals(101, pageMgr.getEntryOffset(LEDGER, 1), "lost offset"));
    }

    /**
     * A reader loads a page from the index file. Before it adds the page to the cache, the same page is loaded,
     * written, flushed and reclaimed by another thread.
     */
    @Test
    public void testLoadedPageIsNotOutdated() throws Exception {
        afterPageRead = () -> runConcurrently(() -> {
            pageMgr.putEntryOffset(LEDGER, 0, 100);
            pageMgr.flushOneOrMoreLedgers(true);
            pageMgr.getEntryOffset(OTHER_LEDGER, 0);
        });
        pageMgr.getEntryOffset(LEDGER, 0);
        awaitConcurrentTasks();
        assertEquals(100, pageMgr.getEntryOffset(LEDGER, 0), "lost offset");

        // the page must not overwrite the offset in the index file either
        pageMgr.putEntryOffset(LEDGER, 1, 101);
        pageMgr.flushOneOrMoreLedgers(true);
        reclaimAllPages();
        assertEquals(100, pageMgr.getEntryOffset(LEDGER, 0), "lost offset");
        assertEquals(101, pageMgr.getEntryOffset(LEDGER, 1));
    }

    /**
     * While a page is added to a ledger, the only other page of this ledger is reclaimed.
     */
    @Test
    public void testPageIsNotAddedToDroppedPageTable() throws Exception {
        pageMgr.putEntryOffset(LEDGER, 0, 100);
        pageMgr.flushOneOrMoreLedgers(true);

        setPageTable(new ConcurrentHashMap<Long, LedgerEntryPage>() {
            private void beforePut(Long firstEntry) {
                if (firstEntry == ENTRIES_PER_PAGE) {
                    runConcurrently(() -> pageMgr.getEntryOffset(OTHER_LEDGER, 0));
                }
            }

            @Override
            public LedgerEntryPage put(Long firstEntry, LedgerEntryPage lep) {
                beforePut(firstEntry);
                return super.put(firstEntry, lep);
            }

            @Override
            public LedgerEntryPage putIfAbsent(Long firstEntry, LedgerEntryPage lep) {
                beforePut(firstEntry);
                return super.putIfAbsent(firstEntry, lep);
            }
        });
        pageMgr.putEntryOffset(LEDGER, ENTRIES_PER_PAGE, 110);
        awaitConcurrentTasks();

        assertEquals(110, pageMgr.getEntryOffset(LEDGER, ENTRIES_PER_PAGE), "lost offset");
        assertEquals(100, pageMgr.getEntryOffset(LEDGER, 0));
    }

    /**
     * The last user of a page releases it, and the ledger is deleted before the release calls back.
     */
    @Test
    public void testDeletedPageIsFreedOnce() throws Exception {
        LedgerEntryPage lep = pageMgr.getLedgerEntryPage(LEDGER, 0);
        // use up the page limit, so that pages have to come from the free list
        pageMgr.getEntryOffset(THIRD_LEDGER, 0);

        lep.releasePageNoCallback();
        pageMgr.removePagesForLedger(LEDGER);
        ((LEPStateChangeCallback) (Object) pageMgr.pageMapAndList).onResetInUse(lep);

        try (LedgerEntryPage first = pageMgr.getLedgerEntryPage(OTHER_LEDGER, 0);
                LedgerEntryPage second = pageMgr.getLedgerEntryPage(OTHER_LEDGER, ENTRIES_PER_PAGE)) {
            assertNotSame(first, second);
        }
    }

    /**
     * Reading the index file fails with something else than an IOException.
     */
    @Test
    public void testPageIsFreedWhenLoadFails() throws Exception {
        // leaves one page for the others
        LedgerEntryPage usedPage = pageMgr.getLedgerEntryPage(THIRD_LEDGER, 0);
        afterPageRead = () -> {
            throw new IllegalStateException("injected");
        };
        assertThrows(IllegalStateException.class, () -> pageMgr.getEntryOffset(LEDGER, 0));

        FutureTask<Long> read = new FutureTask<>(() -> pageMgr.getEntryOffset(LEDGER, 0));
        Thread reader = new Thread(read, "reader");
        reader.setDaemon(true);
        reader.start();
        try {
            // without a free page this waits until usedPage is released
            assertEquals(0, read.get(10, TimeUnit.SECONDS));
        } finally {
            usedPage.releasePage();
            reader.join();
        }
    }

    /**
     * One thread sets offsets while another one completes flushes of the same page. The order is not fixed here, so
     * this tries many times. The threads never wait for each other, and a slow machine just does fewer rounds.
     */
    @Test
    public void testPageStaysDirtyWhenOffsetIsSetDuringFlush() throws Exception {
        LedgerEntryPage lep = new LedgerEntryPage(PAGE_SIZE, ENTRIES_PER_PAGE);
        lep.usePage();
        AtomicInteger flushedVersion = new AtomicInteger();
        AtomicBoolean stop = new AtomicBoolean();
        FutureTask<Void> flusher = new FutureTask<>(() -> {
            for (int i = 0; !stop.get(); i++) {
                int version = lep.getVersion();
                flushedVersion.set(version);
                lep.setClean(version);
                // vary the distance between two flushes
                for (int spin = i % 8; spin > 0; spin--) {
                    Thread.onSpinWait();
                }
            }
            return null;
        });
        Thread flusherThread = new Thread(flusher, "flusher");
        flusherThread.setDaemon(true);
        flusherThread.start();

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        int rounds = 0;
        int wrong = 0;
        while (rounds < 2000000 && System.nanoTime() < deadline) {
            lep.setOffset(rounds++, 0);
            // only this thread changes the version, so a clean page was flushed with the current one
            if (lep.isClean() && flushedVersion.get() != lep.getVersion()) {
                wrong++;
            }
        }
        stop.set(true);
        flusher.get();
        assertEquals(0, wrong, "times in " + rounds + " rounds that the page was clean with an offset not flushed");
    }
}
