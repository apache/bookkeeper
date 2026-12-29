/*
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
 */
package org.apache.bookkeeper.bookie;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import com.google.common.util.concurrent.Uninterruptibles;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests cancellation observed by both journal workers during shutdown. */
public class JournalShutdownInterruptionTest {
    private static final int WAIT_SECONDS = 8;
    private static final int PREALLOCATION_BYTES = 1024 * 1024;

    @TempDir
    Path tempDir;

    @Test
    public void testWriterRecognizesForceWorkerCancellation() throws Exception {
        assertShutdownDuringForce(WriterTiming.BEFORE_CHANNEL_CHECK, true);
    }

    @Test
    public void testWriterAlreadyInIoRecognizesForceWorkerCancellation() throws Exception {
        assertShutdownDuringForce(WriterTiming.DURING_FILE_WRITE, true);
    }

    @Test
    public void testPreallocationRecognizesForceWorkerCancellation() throws Exception {
        assertShutdownDuringForce(WriterTiming.DURING_PREALLOCATION, true);
    }

    @Test
    public void testWriterCloseFailureWithoutForceWorkerCancellationIsFatal() throws Exception {
        assertShutdownDuringForce(WriterTiming.DURING_FILE_WRITE, false);
    }

    @Test
    public void testPreallocationCloseWithoutForceWorkerCancellationIsFatal() throws Exception {
        assertShutdownDuringForce(WriterTiming.DURING_PREALLOCATION, false);
    }

    private void assertShutdownDuringForce(WriterTiming timing, boolean forceCancelled) throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(null);
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setAllowLoopback(true);
        conf.setBookiePort(0);
        conf.setAllowEphemeralPorts(true);
        conf.setJournalRemovePagesFromCache(false);
        conf.setJournalSyncData(true);
        conf.setJournalFlushWhenQueueEmpty(true);
        conf.setJournalChannelProvider(ProbeChannelProvider.class.getName());
        conf.setProperty("journalPreAllocSizeMB", 1);
        conf.setJournalDirName(Files.createDirectory(tempDir.resolve("journal")).toString());
        conf.setLedgerDirNames(new String[] {Files.createDirectory(tempDir.resolve("ledger")).toString()});
        conf.setLedgerStorageClass(SortedLedgerStorage.class.getName());
        BookieImpl bookie = new TestBookieImpl(conf);
        Journal journal = bookie.journals.get(0);
        ProbeChannel probe = new ProbeChannel(timing, forceCancelled);
        ((ProbeChannelProvider) journal.fileChannelProvider).probe = probe;
        Thread forceWorker = journal.forceWriteThread;
        UncleanShutdownDetection marker = new UncleanShutdownDetectionImpl(bookie.getLedgerDirsManager());
        BookieServer server = new BookieServer(conf, bookie, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, marker);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            server.start();
            assertTrue(server.isRunning());
            assertTrue(marker.lastShutdownWasUnclean());
            enqueue(journal, 0L, 24);
            await(probe.forceEntered, "real force worker entered BufferedChannel.forceWrite");
            int entrySize = timing == WriterTiming.DURING_FILE_WRITE ? 24 : PREALLOCATION_BYTES;
            enqueue(journal, 1L, entrySize);
            await(probe.writerEntered, "same channel second write entered");
            Future<?> shutdown = executor.submit(server::shutdown);
            await(probe.forceInterrupted, "normal shutdown interrupted force worker");
            if (timing != WriterTiming.BEFORE_CHANNEL_CHECK) {
                // The writer may see the channel close before the force worker publishes its exception.
                probe.resumeWriter.countDown();
                await(probe.writerFailed, "writer observed closed channel");
            }
            probe.reportForceResult.countDown();
            forceWorker.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
            assertFalse(forceWorker.isAlive());
            probe.resumeWriter.countDown();
            shutdown.get(WAIT_SECONDS, TimeUnit.SECONDS);
            IOException error = probe.writerFailure.get();
            if (timing == WriterTiming.BEFORE_CHANNEL_CHECK) {
                // Preallocation completed before the force cancellation. The writer then
                // stopped at BufferedChannel.checkWritable without issuing another write.
                assertNull(error);
            } else {
                assertTrue(error instanceof ClosedChannelException);
                assertFalse(error instanceof ClosedByInterruptException);
            }
            int expectedExit = forceCancelled ? ExitCode.OK : ExitCode.BOOKIE_EXCEPTION;
            assertEquals(expectedExit, server.getExitCode());
            assertEquals(expectedExit, bookie.getExitCode());
            assertEquals(!forceCancelled, marker.lastShutdownWasUnclean());
            assertEquals(!forceCancelled, journal.hasUnexpectedExit());
            assertEquals(0L, journal.getMemoryUsage());
        } finally {
            probe.unblockForce.countDown();
            probe.resumeWriter.countDown();
            probe.reportForceResult.countDown();
            executor.shutdownNow();
            server.shutdown();
        }
    }

    private static void enqueue(Journal journal, long entryId, int size) throws InterruptedException {
        ByteBuf entry = Unpooled.buffer(size).writeLong(1L).writeLong(entryId).writeLong(0L);
        try {
            entry.writeZero(size - entry.writerIndex());
            journal.logAddEntry(entry, false, (rc, lid, id, address, ctx) -> { }, null);
        } finally {
            entry.release();
        }
    }

    private static void await(CountDownLatch latch, String step) throws InterruptedException {
        if (!latch.await(WAIT_SECONDS, TimeUnit.SECONDS)) {
            throw new AssertionError("Timed out: " + step);
        }
    }

    private enum WriterTiming {
        BEFORE_CHANNEL_CHECK, DURING_FILE_WRITE, DURING_PREALLOCATION
    }

    /** Supplies a controlled file channel to the Journal owned by the Bookie. */
    public static class ProbeChannelProvider extends DefaultFileChannelProvider {
        private ProbeChannel probe;

        @Override
        public BookieFileChannel open(File file, ServerConfiguration conf) throws IOException {
            BookieFileChannel delegate = super.open(file, conf);
            BookieFileChannel controlled = mock(BookieFileChannel.class, delegatesTo(delegate));
            doAnswer(invocation -> probe.control(delegate.getFileChannel())).when(controlled).getFileChannel();
            return controlled;
        }
    }

    private static final class ProbeChannel {
        private final WriterTiming timing;
        private final boolean forceCancelled;
        private final CountDownLatch forceEntered = new CountDownLatch(1);
        private final CountDownLatch forceInterrupted = new CountDownLatch(1);
        private final CountDownLatch writerEntered = new CountDownLatch(1);
        private final CountDownLatch resumeWriter = new CountDownLatch(1);
        private final CountDownLatch unblockForce = new CountDownLatch(1);
        private final CountDownLatch reportForceResult = new CountDownLatch(1);
        private final CountDownLatch writerFailed = new CountDownLatch(1);
        private final AtomicReference<IOException> writerFailure = new AtomicReference<>();

        private ProbeChannel(WriterTiming timing, boolean forceCancelled) {
            this.timing = timing;
            this.forceCancelled = forceCancelled;
        }

        private FileChannel control(FileChannel channel) throws IOException {
            FileChannel controlled = mock(FileChannel.class, delegatesTo(channel));
            doAnswer(invocation -> {
                if (timing == WriterTiming.DURING_FILE_WRITE && forceEntered.getCount() == 0) {
                    pauseWriter();
                }
                ByteBuffer buffer = invocation.getArgument(0);
                return observeWrite(() -> channel.write(buffer));
            }).when(controlled).write(any(ByteBuffer.class));
            doAnswer(invocation -> {
                long position = invocation.getArgument(1);
                // The first positional write reserves the initial 1 MiB during header creation.
                boolean growingJournal = position >= PREALLOCATION_BYTES;
                if (growingJournal && timing == WriterTiming.DURING_PREALLOCATION) {
                    pauseWriter();
                }
                int written = observeWrite(() -> channel.write(invocation.getArgument(0), position));
                if (growingJournal && timing == WriterTiming.BEFORE_CHANNEL_CHECK) {
                    pauseWriter();
                }
                return written;
            }).when(controlled).write(any(ByteBuffer.class), anyLong());
            doAnswer(invocation -> {
                if (!Thread.currentThread().getName().equals("ForceWriteThread")) {
                    channel.force(invocation.getArgument(0));
                    return null;
                }
                forceEntered.countDown();
                try {
                    unblockForce.await();
                    return null;
                } catch (InterruptedException e) {
                    // Match an interrupted FileChannel.force: close the shared channel
                    // and throw ClosedByInterruptException with the interrupt flag set.
                    channel.close();
                    forceInterrupted.countDown();
                    Uninterruptibles.awaitUninterruptibly(reportForceResult);
                    Thread.currentThread().interrupt();
                    if (forceCancelled) {
                        throw new ClosedByInterruptException();
                    }
                    // A closed channel with no matching force cancellation is still a failure.
                    return null;
                }
            }).when(controlled).force(anyBoolean());
            return controlled;
        }

        private void pauseWriter() {
            writerEntered.countDown();
            Uninterruptibles.awaitUninterruptibly(resumeWriter);
        }

        private int observeWrite(ChannelWrite write) throws IOException {
            try {
                return write.run();
            } catch (IOException e) {
                writerFailure.set(e);
                writerFailed.countDown();
                throw e;
            }
        }
    }

    @FunctionalInterface
    private interface ChannelWrite {
        int run() throws IOException;
    }
}
