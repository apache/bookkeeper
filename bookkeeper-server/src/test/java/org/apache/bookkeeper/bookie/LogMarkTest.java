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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.bookie.Journal.LastLogMark;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link LogMark} and {@link Journal.LastLogMark} atomic snapshot semantics.
 */
public class LogMarkTest {

    private static final int ITERATIONS = 300_000;

    @TempDir
    public Path tempDir;

    /**
     * Maps each journal file id to a unique expected offset, alternating between
     * large pre-roll offsets and small post-roll offsets.
     */
    private static long expectedOffset(long logFileId) {
        return ((logFileId & 1L) == 0 ? 512L : 64L * 1024 * 1024) + logFileId;
    }

    @Test
    public void testMarkLogAtomicSnapshotUnderConcurrentRoll() throws Exception {
        File journalDir = Files.createTempDirectory(tempDir, "journal").toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
                .setJournalDirName(journalDir.getPath())
                .setMetadataServiceUri(null);
        LedgerDirsManager ledgerDirsManager = mock(LedgerDirsManager.class);
        Journal journal = new Journal(0, journalDir, conf, ledgerDirsManager);

        LastLogMark lastLogMark = journal.getLastLogMark();
        lastLogMark.setCurLogMark(1L, expectedOffset(1L));

        AtomicBoolean stop = new AtomicBoolean(false);
        CountDownLatch writerStarted = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> writer = executor.submit(() -> {
                long id = 1L;
                writerStarted.countDown();
                while (!stop.get()) {
                    id++;
                    lastLogMark.setCurLogMark(id, expectedOffset(id));
                }
            });
            assertTrue(writerStarted.await(5, TimeUnit.SECONDS));

            for (int i = 0; i < ITERATIONS; i++) {
                LastLogMark captured = lastLogMark.markLog();
                LogMark mark = captured.getCurMark();
                long capturedId = mark.getLogFileId();
                long capturedOffset = mark.getLogFileOffset();
                assertEquals(expectedOffset(capturedId), capturedOffset,
                        "Torn LogMark captured by markLog(): (" + capturedId + ", " + capturedOffset + ")");
            }

            stop.set(true);
            writer.get(5, TimeUnit.SECONDS);
        } finally {
            stop.set(true);
            executor.shutdownNow();
        }
    }

    @Test
    public void testCopyConstructorAtomicSnapshotUnderConcurrentUpdate() throws Exception {
        LogMark source = new LogMark(1L, expectedOffset(1L));

        AtomicBoolean stop = new AtomicBoolean(false);
        CountDownLatch writerStarted = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> writer = executor.submit(() -> {
                long id = 1L;
                writerStarted.countDown();
                while (!stop.get()) {
                    id++;
                    source.setLogMark(id, expectedOffset(id));
                }
            });
            assertTrue(writerStarted.await(5, TimeUnit.SECONDS));

            for (int i = 0; i < ITERATIONS; i++) {
                LogMark copy = new LogMark(source);
                long copiedId = copy.getLogFileId();
                long copiedOffset = copy.getLogFileOffset();
                assertEquals(expectedOffset(copiedId), copiedOffset,
                        "Torn LogMark captured by copy constructor: (" + copiedId + ", " + copiedOffset + ")");
            }

            stop.set(true);
            writer.get(5, TimeUnit.SECONDS);
        } finally {
            stop.set(true);
            executor.shutdownNow();
        }
    }

    @Test
    public void testCompareAtomicUnderConcurrentRoll() throws Exception {
        // probe (1, 500) is strictly less than both (1, 1000) and (2, 100).
        // A non-atomic two-read compare can read fileId=1 before roll and offset=100 after roll,
        // falsely returning > 0.
        LogMark probe = new LogMark(1L, 500L);
        LogMark target = new LogMark(1L, 1000L);

        AtomicBoolean stop = new AtomicBoolean(false);
        CountDownLatch writerStarted = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> writer = executor.submit(() -> {
                boolean toggle = false;
                writerStarted.countDown();
                while (!stop.get()) {
                    if (toggle) {
                        target.setLogMark(1L, 1000L);
                    } else {
                        target.setLogMark(2L, 100L);
                    }
                    toggle = !toggle;
                }
            });
            assertTrue(writerStarted.await(5, TimeUnit.SECONDS));

            for (int i = 0; i < ITERATIONS; i++) {
                assertTrue(probe.compare(target) < 0,
                        "Non-atomic compare observed torn pair on target");
            }

            stop.set(true);
            writer.get(5, TimeUnit.SECONDS);
        } finally {
            stop.set(true);
            executor.shutdownNow();
        }
    }

    @Test
    public void testSnapshotAtomicUnderConcurrentUpdate() throws Exception {
        LogMark source = new LogMark(1L, expectedOffset(1L));

        AtomicBoolean stop = new AtomicBoolean(false);
        CountDownLatch writerStarted = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> writer = executor.submit(() -> {
                long id = 1L;
                writerStarted.countDown();
                while (!stop.get()) {
                    id++;
                    source.setLogMark(id, expectedOffset(id));
                }
            });
            assertTrue(writerStarted.await(5, TimeUnit.SECONDS));

            for (int i = 0; i < ITERATIONS; i++) {
                LogMark snap = source.snapshot();
                long snapId = snap.getLogFileId();
                long snapOffset = snap.getLogFileOffset();
                assertEquals(expectedOffset(snapId), snapOffset,
                        "Torn LogMark captured by snapshot(): (" + snapId + ", " + snapOffset + ")");
            }

            stop.set(true);
            writer.get(5, TimeUnit.SECONDS);
        } finally {
            stop.set(true);
            executor.shutdownNow();
        }

        // Snapshot must be independent of subsequent updates to the original.
        source.setLogMark(10L, 200L);
        LogMark snap = source.snapshot();
        source.setLogMark(11L, 300L);
        assertEquals(10L, snap.getLogFileId());
        assertEquals(200L, snap.getLogFileOffset());
    }

    @Test
    public void testSetLogMarkFromOtherAtomicAndDeadlockFree() throws Exception {
        LogMark source = new LogMark(1L, expectedOffset(1L));
        LogMark dest = new LogMark();

        AtomicBoolean stop = new AtomicBoolean(false);
        CountDownLatch writerStarted = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> writer = executor.submit(() -> {
                long id = 1L;
                writerStarted.countDown();
                while (!stop.get()) {
                    id++;
                    source.setLogMark(id, expectedOffset(id));
                }
            });
            assertTrue(writerStarted.await(5, TimeUnit.SECONDS));

            for (int i = 0; i < ITERATIONS; i++) {
                dest.setLogMark(source);
                long copiedId = dest.getLogFileId();
                long copiedOffset = dest.getLogFileOffset();
                assertEquals(expectedOffset(copiedId), copiedOffset,
                        "Torn LogMark captured by setLogMark(LogMark): (" + copiedId + ", " + copiedOffset + ")");
            }

            stop.set(true);
            writer.get(5, TimeUnit.SECONDS);

            // Bidirectional concurrent setLogMark must not deadlock.
            LogMark a = new LogMark(1L, 100L);
            LogMark b = new LogMark(2L, 200L);
            Future<?> t1 = executor.submit(() -> {
                for (int i = 0; i < 50_000; i++) {
                    a.setLogMark(b);
                }
            });
            Future<?> t2 = executor.submit(() -> {
                for (int i = 0; i < 50_000; i++) {
                    b.setLogMark(a);
                }
            });
            t1.get(10, TimeUnit.SECONDS);
            t2.get(10, TimeUnit.SECONDS);
        } finally {
            stop.set(true);
            executor.shutdownNow();
        }
    }

    @Test
    public void testCompareDeadlockFreeAndBoundaryValues() throws Exception {
        LogMark a = new LogMark(1L, 100L);
        LogMark b = new LogMark(2L, 200L);
        assertEquals(-1, a.compare(b));
        assertEquals(1, b.compare(a));
        assertEquals(0, a.compare(new LogMark(1L, 100L)));
        assertEquals(-1, new LogMark(0L, 0L).compare(LogMark.MAX_VALUE));
        assertEquals(1, LogMark.MAX_VALUE.compare(new LogMark(0L, 0L)));
        assertEquals(0, LogMark.MAX_VALUE.compare(LogMark.MAX_VALUE.snapshot()));

        // Bidirectional concurrent compare must not deadlock.
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> t1 = executor.submit(() -> {
                for (int i = 0; i < 50_000; i++) {
                    assertEquals(-1, a.compare(b));
                }
            });
            Future<?> t2 = executor.submit(() -> {
                for (int i = 0; i < 50_000; i++) {
                    assertEquals(1, b.compare(a));
                }
            });
            t1.get(10, TimeUnit.SECONDS);
            t2.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }
}
