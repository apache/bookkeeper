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

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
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
import org.junit.Test;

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
            assertTrue("flush did not reach forceWrite", forceStarted.await(10, TimeUnit.SECONDS));

            Future<Long> addFuture = addExecutor.submit(() -> manager.addEntry(0L, entry, false));
            // With the manager monitor held across the fsync, this would time out.
            addFuture.get(5, TimeUnit.SECONDS);
            assertTrue("flush should still be waiting in forceWrite", flushThread.isAlive());

            releaseForce.countDown();
            flushThread.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse("flush thread did not finish", flushThread.isAlive());
            assertNull("flush should succeed", flushFailure.get());
        } finally {
            releaseForce.countDown();
            addExecutor.shutdownNow();
            entry.release();
            entryLogger.close();
        }
    }
}
