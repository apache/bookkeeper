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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.bookie.DefaultEntryLogger.BufferedLogChannel;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.jupiter.api.Test;

/**
 * Verifies that a flush waiting in fsync does not block {@code addEntry}.
 */
public class EntryLogManagerFlushConcurrencyTest {

    @Test
    public void testAddEntryIsNotBlockedWhileFlushIsInForceWrite() throws Exception {
        File ledgerDir = Files.createTempDirectory("entrylog-flush-concurrency").toFile();
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setLedgerDirNames(new String[] {ledgerDir.getPath()});
        conf.setEntryLogFilePreAllocationEnabled(false);
        LedgerDirsManager ledgerDirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()));

        CountDownLatch forceStarted = new CountDownLatch(1);
        CountDownLatch releaseForce = new CountDownLatch(1);
        AtomicLong filePosition = new AtomicLong();
        FileChannel fileChannel = mock(FileChannel.class);
        when(fileChannel.position()).thenAnswer(invocation -> filePosition.get());
        when(fileChannel.write(any(ByteBuffer.class))).thenAnswer(invocation -> {
            ByteBuffer buffer = invocation.getArgument(0);
            int written = buffer.remaining();
            buffer.position(buffer.limit());
            filePosition.addAndGet(written);
            return written;
        });
        doAnswer(invocation -> {
            forceStarted.countDown();
            releaseForce.await(10, TimeUnit.SECONDS);
            return null;
        }).when(fileChannel).force(anyBoolean());

        File logFile = File.createTempFile("entrylog", ".log");
        logFile.deleteOnExit();
        BufferedLogChannel logChannel = new BufferedLogChannel(UnpooledByteBufAllocator.DEFAULT, fileChannel,
                64, 64, 1L, logFile, 0);

        DefaultEntryLogger entryLogger = new DefaultEntryLogger(conf, ledgerDirsManager);
        AtomicReference<IOException> flushFailure = new AtomicReference<>();
        ExecutorService addExecutor = Executors.newSingleThreadExecutor();
        ByteBuf entry = Unpooled.wrappedBuffer(new byte[10]);
        try {
            EntryLogManagerForSingleEntryLog manager =
                    (EntryLogManagerForSingleEntryLog) entryLogger.getEntryLogManager();
            manager.setCurrentLogForLedgerAndAddToRotate(0L, logChannel);

            Thread flushThread = new Thread(() -> {
                try {
                    manager.flush();
                } catch (IOException e) {
                    flushFailure.set(e);
                }
            }, "entry-log-flush");
            flushThread.start();
            assertTrue(forceStarted.await(10, TimeUnit.SECONDS), "flush did not reach forceWrite");

            Future<Long> addFuture = addExecutor.submit(() -> manager.addEntry(0L, entry, false));
            // With the manager monitor held across the fsync, this would time out.
            addFuture.get(5, TimeUnit.SECONDS);
            assertTrue(flushThread.isAlive(), "flush should still be waiting in forceWrite");

            releaseForce.countDown();
            flushThread.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse(flushThread.isAlive(), "flush thread did not finish");
            assertNull(flushFailure.get(), "flush should succeed");
        } finally {
            releaseForce.countDown();
            addExecutor.shutdownNow();
            entry.release();
            entryLogger.close();
        }
    }

    @Test
    public void testPerLedgerRotationHandoffNotBlockedWhileFlushIsInForceWrite() throws Exception {
        File ledgerDir = Files.createTempDirectory("entrylog-perledger-concurrency").toFile();
        CountDownLatch forceStarted = new CountDownLatch(1);
        CountDownLatch releaseForce = new CountDownLatch(1);
        BufferedLogChannel current = newBlockingChannel(forceStarted, releaseForce, 1L);
        BufferedLogChannel replacement = newWritableChannel(2L);
        DefaultEntryLogger entryLogger = newEntryLogger(ledgerDir, true);
        AtomicReference<IOException> flushFailure = new AtomicReference<>();
        ExecutorService handoffExecutor = Executors.newSingleThreadExecutor();
        ByteBuf entry = Unpooled.wrappedBuffer(new byte[10]);
        Thread flushThread = new Thread(() -> {
            try {
                entryLogger.getEntryLogManager().flush();
            } catch (IOException e) {
                flushFailure.set(e);
            }
        }, "entry-log-flush");
        try {
            EntryLogManagerForEntryLogPerLedger manager =
                    (EntryLogManagerForEntryLogPerLedger) entryLogger.getEntryLogManager();
            manager.setCurrentLogForLedgerAndAddToRotate(0L, current);
            flushThread.start();
            assertTrue(forceStarted.await(10, TimeUnit.SECONDS), "flush did not reach forceWrite");

            Future<Long> handoff = handoffExecutor.submit(() -> {
                manager.setCurrentLogForLedgerAndAddToRotate(0L, replacement);
                return manager.addEntry(0L, entry, false);
            });
            // With the manager monitor held across the fsync, rotation would time out here.
            Long location = handoff.get(5, TimeUnit.SECONDS);
            assertEquals(2L, (long) (location >>> 32), "entry must be written to the replacement log");
            assertTrue(replacement.position() > 0, "replacement channel must receive the entry");
            assertTrue(flushThread.isAlive(), "flush should still be waiting in forceWrite");

            releaseForce.countDown();
            flushThread.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse(flushThread.isAlive(), "flush thread did not finish");
            assertNull(flushFailure.get(), "flush should succeed");
        } finally {
            releaseForce.countDown();
            flushThread.join(TimeUnit.SECONDS.toMillis(10));
            handoffExecutor.shutdownNow();
            entry.release();
            entryLogger.close();
        }
    }

    @Test
    public void testCheckpointWaitsForInProgressFlush() throws Exception {
        File ledgerDir = Files.createTempDirectory("entrylog-checkpoint-concurrency").toFile();
        CountDownLatch forceStarted = new CountDownLatch(1);
        CountDownLatch releaseForce = new CountDownLatch(1);
        BufferedLogChannel current = newBlockingChannel(forceStarted, releaseForce, 1L);
        DefaultEntryLogger entryLogger = newEntryLogger(ledgerDir, false);
        AtomicReference<IOException> flushFailure = new AtomicReference<>();
        AtomicReference<IOException> checkpointFailure = new AtomicReference<>();
        CountDownLatch checkpointStarted = new CountDownLatch(1);
        CountDownLatch checkpointDone = new CountDownLatch(1);
        Thread flushThread = new Thread(() -> {
            try {
                entryLogger.getEntryLogManager().flush();
            } catch (IOException e) {
                flushFailure.set(e);
            }
        }, "entry-log-flush");
        Thread checkpointThread = new Thread(() -> {
            checkpointStarted.countDown();
            try {
                entryLogger.getEntryLogManager().checkpoint();
            } catch (IOException e) {
                checkpointFailure.set(e);
            } finally {
                checkpointDone.countDown();
            }
        }, "entry-log-checkpoint");
        try {
            EntryLogManagerForSingleEntryLog manager =
                    (EntryLogManagerForSingleEntryLog) entryLogger.getEntryLogManager();
            manager.setCurrentLogForLedgerAndAddToRotate(0L, current);
            flushThread.start();
            assertTrue(forceStarted.await(10, TimeUnit.SECONDS), "flush did not reach forceWrite");

            checkpointThread.start();
            assertTrue(checkpointStarted.await(10, TimeUnit.SECONDS), "checkpoint did not start");
            // flush() holds flushLock while waiting in fsync, so checkpoint() must wait.
            assertFalse(checkpointDone.await(500, TimeUnit.MILLISECONDS),
                    "checkpoint must wait for the in-progress flush");

            releaseForce.countDown();
            assertTrue(checkpointDone.await(10, TimeUnit.SECONDS), "checkpoint should finish after the flush");
            flushThread.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse(flushThread.isAlive(), "flush thread did not finish");
            assertNull(flushFailure.get(), "flush should succeed");
            assertNull(checkpointFailure.get(), "checkpoint should succeed");
        } finally {
            releaseForce.countDown();
            flushThread.join(TimeUnit.SECONDS.toMillis(10));
            checkpointThread.join(TimeUnit.SECONDS.toMillis(10));
            entryLogger.close();
        }
    }

    private static DefaultEntryLogger newEntryLogger(File ledgerDir, boolean perLedger) throws IOException {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setLedgerDirNames(new String[] {ledgerDir.getPath()});
        conf.setEntryLogFilePreAllocationEnabled(false);
        conf.setEntryLogPerLedgerEnabled(perLedger);
        LedgerDirsManager ledgerDirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()));
        return new DefaultEntryLogger(conf, ledgerDirsManager);
    }

    private static BufferedLogChannel newBlockingChannel(CountDownLatch forceStarted, CountDownLatch releaseForce,
                                                         long logId) throws IOException {
        AtomicLong position = new AtomicLong();
        FileChannel fileChannel = newWritableFileChannel(position);
        doAnswer(invocation -> {
            forceStarted.countDown();
            releaseForce.await(10, TimeUnit.SECONDS);
            return null;
        }).when(fileChannel).force(anyBoolean());
        return newChannel(fileChannel, logId);
    }

    private static BufferedLogChannel newWritableChannel(long logId) throws IOException {
        return newChannel(newWritableFileChannel(new AtomicLong()), logId);
    }

    private static FileChannel newWritableFileChannel(AtomicLong position) throws IOException {
        FileChannel fileChannel = mock(FileChannel.class);
        when(fileChannel.position()).thenAnswer(invocation -> position.get());
        when(fileChannel.write(any(ByteBuffer.class))).thenAnswer(invocation -> {
            ByteBuffer buffer = invocation.getArgument(0);
            int written = buffer.remaining();
            buffer.position(buffer.limit());
            position.addAndGet(written);
            return written;
        });
        return fileChannel;
    }

    private static BufferedLogChannel newChannel(FileChannel fileChannel, long logId) throws IOException {
        File logFile = File.createTempFile("entrylog", ".log");
        logFile.deleteOnExit();
        return new BufferedLogChannel(UnpooledByteBufAllocator.DEFAULT, fileChannel, 64, 64, logId, logFile, 0);
    }
}
