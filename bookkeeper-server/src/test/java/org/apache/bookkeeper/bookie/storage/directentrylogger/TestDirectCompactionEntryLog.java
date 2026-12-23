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
package org.apache.bookkeeper.bookie.storage.directentrylogger;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;

import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.bookie.storage.CompactionEntryLog;
import org.apache.bookkeeper.common.util.nativeio.NativeIO;
import org.apache.bookkeeper.common.util.nativeio.NativeIOException;
import org.apache.bookkeeper.test.TmpDirs;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

/**
 * TestDirectCompactionEntryLog.
 */
@DisabledOnOs(OS.WINDOWS)
public class TestDirectCompactionEntryLog {
    private static final Logger LOG = Logger.get(TestDirectCompactionEntryLog.class);

    private final TmpDirs tmpDirs = new TmpDirs();
    private ExecutorService writeExecutor;

    @AfterEach
    public void cleanup() throws Exception {
        if (writeExecutor != null) {
            writeExecutor.shutdownNow();
        }
        tmpDirs.cleanup();
    }

    /**
     * A pure-Java {@link NativeIO} that tracks which file descriptors are open, so the test can
     * assert that a log releases its descriptor when it is aborted. It performs no real I/O, so
     * the test does not depend on the platform-specific JNI library.
     */
    private static class TrackingNativeIO implements NativeIO {
        final Set<Integer> openFds = Collections.synchronizedSet(new HashSet<>());
        final AtomicInteger closeCalls = new AtomicInteger();
        // order of open/pwrite/close calls, as "open", "pwrite fd=<fd>", "close fd=<fd>"
        final List<String> events = Collections.synchronizedList(new ArrayList<>());
        volatile boolean failFsync;
        private final AtomicInteger nextFd = new AtomicInteger(100);

        @Override
        public int open(String pathname, int flags, int mode) {
            int fd = nextFd.getAndIncrement();
            openFds.add(fd);
            events.add("open fd=" + fd);
            return fd;
        }

        @Override
        public int fsync(int fd) throws NativeIOException {
            if (failFsync) {
                throw new NativeIOException("fsync failed for test", 5);
            }
            return 0;
        }

        @Override
        public int fallocate(int fd, int mode, long offset, long len) {
            return 0;
        }

        @Override
        public int posix_fadvise(int fd, long offset, long len, int flag) {
            return 0;
        }

        @Override
        public int pwrite(int fd, long pointer, int count, long offset) {
            events.add("pwrite fd=" + fd);
            return count;
        }

        @Override
        public long posix_memalign(int alignment, int size) {
            return 0;
        }

        @Override
        public void free(long pointer) {
        }

        @Override
        public long lseek(int fd, long offset, int whence) {
            return offset;
        }

        @Override
        public long pread(int fd, long pointer, long size, long offset) {
            return size;
        }

        @Override
        public int close(int fd) {
            closeCalls.incrementAndGet();
            events.add("close fd=" + fd);
            openFds.remove(fd);
            return 0;
        }
    }

    @Test
    public void testAbortClosesWriterFd() throws Exception {
        File ledgerDir = tmpDirs.createNew("abortClosesWriter", "logs");
        TrackingNativeIO io = new TrackingNativeIO();
        writeExecutor = Executors.newSingleThreadExecutor();
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT * 4, 8)) {
            CompactionEntryLog compactionLog = DirectCompactionEntryLog.newLog(
                    1, 2, ledgerDir, 1 << 24, writeExecutor, buffers, io, ByteBufAllocator.DEFAULT, LOG);

            // creating the compaction log opened a file descriptor for its writer; that descriptor
            // is one of the resources held by this log
            assertThat("compaction log should hold an open fd", io.openFds, hasSize(1));

            compactionLog.abort();

            // CompactionEntryLog#abort() is documented to delete any resources held by this log.
            // Aborting must close the writer, releasing the file descriptor (and with it the pooled
            // write buffer held by the DirectWriter) instead of leaving it allocated for the life
            // of the process.
            assertThat("abort() must close the writer's file descriptor", io.openFds, empty());
        }
    }

    @Test
    public void testAbortAfterMarkCompactedClosesWriterOnce() throws Exception {
        File ledgerDir = tmpDirs.createNew("abortAfterMarkCompacted", "logs");
        TrackingNativeIO io = new TrackingNativeIO();
        writeExecutor = Executors.newSingleThreadExecutor();
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT * 4, 8)) {
            CompactionEntryLog compactionLog = DirectCompactionEntryLog.newLog(
                    1, 2, ledgerDir, 1 << 24, writeExecutor, buffers, io, ByteBufAllocator.DEFAULT, LOG);
            // the fake NativeIO does not create the file, but markCompacted() links it
            assertThat(DirectCompactionEntryLog.compactingFile(ledgerDir, 2).createNewFile(), equalTo(true));

            compactionLog.markCompacted();
            assertThat("markCompacted() must close the writer", io.openFds, empty());
            assertThat(io.closeCalls.get(), equalTo(1));

            // UpdateIndexPhase#abort() aborts a log whose writer was already closed
            compactionLog.abort();
            assertThat("abort() must not close the descriptor a second time", io.closeCalls.get(), equalTo(1));
        }
    }

    @Test
    public void testAbortClosesWriterWhenFlushFails() throws Exception {
        File ledgerDir = tmpDirs.createNew("abortFlushFails", "logs");
        TrackingNativeIO io = new TrackingNativeIO();
        writeExecutor = Executors.newSingleThreadExecutor();
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT * 4, 8)) {
            CompactionEntryLog compactionLog = DirectCompactionEntryLog.newLog(
                    1, 2, ledgerDir, 1 << 24, writeExecutor, buffers, io, ByteBufAllocator.DEFAULT, LOG);
            addEntry(compactionLog);
            assertThat(io.openFds, hasSize(1));

            // the writer still has unflushed data, so closing it flushes and fails on fsync;
            // the descriptor must be released anyway
            io.failFsync = true;
            compactionLog.abort();
            assertThat("abort() must close the writer's file descriptor", io.openFds, empty());
        }
    }

    @Test
    public void testAbortClosesWriterWhenFlushIsInterrupted() throws Exception {
        File ledgerDir = tmpDirs.createNew("abortFlushInterrupted", "logs");
        TrackingNativeIO io = new TrackingNativeIO();
        writeExecutor = Executors.newSingleThreadExecutor();
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT * 4, 8)) {
            CompactionEntryLog compactionLog = DirectCompactionEntryLog.newLog(
                    1, 2, ledgerDir, 1 << 24, writeExecutor, buffers, io, ByteBufAllocator.DEFAULT, LOG);
            addEntry(compactionLog);

            // the flush done by close() fails without a replacement write buffer, which must neither
            // keep the descriptor open nor let an unchecked exception escape abort()
            Thread.currentThread().interrupt();
            try {
                compactionLog.abort();
            } finally {
                // clear the interrupt status for the following tests on this thread
                Thread.interrupted();
            }
            assertThat("abort() must close the writer's file descriptor", io.openFds, empty());
        }
    }

    @Test
    public void testAbortWaitsForQueuedHeaderWriteBeforeClosingFd() throws Exception {
        abortWhileWriteExecutorIsBlocked("abortQueuedHeader", false);
    }

    @Test
    public void testAbortWaitsForQueuedWritesWhenFlushIsInterrupted() throws Exception {
        abortWhileWriteExecutorIsBlocked("abortQueuedInterrupted", true);
    }

    /**
     * Abort a log while the write executor is still busy, so the writes it submitted earlier (the header
     * written when the log is created, and the buffered entry when {@code interrupted}) are queued.
     * Closing the descriptor before they run would make them hit a closed descriptor.
     */
    private void abortWhileWriteExecutorIsBlocked(String name, boolean interrupted) throws Exception {
        File ledgerDir = tmpDirs.createNew(name, "logs");
        TrackingNativeIO io = new TrackingNativeIO();
        writeExecutor = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT * 4, 8)) {
            writeExecutor.submit(() -> {
                release.await();
                return null;
            });
            CompactionEntryLog compactionLog = DirectCompactionEntryLog.newLog(
                    1, 2, ledgerDir, 1 << 24, writeExecutor, buffers, io, ByteBufAllocator.DEFAULT, LOG);
            if (interrupted) {
                addEntry(compactionLog);
            }

            AtomicBoolean interruptRestored = new AtomicBoolean();
            Thread aborter = new Thread(() -> {
                if (interrupted) {
                    // makes the flush done by close() fail after it queued its write
                    Thread.currentThread().interrupt();
                }
                compactionLog.abort();
                interruptRestored.set(Thread.currentThread().isInterrupted());
            }, "aborter");
            aborter.start();

            // abort() has to wait for the queued writes; without the wait it returns right away
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (aborter.getState() == Thread.State.RUNNABLE && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat("abort() must not close the fd while writes are queued",
                    io.events.contains("close fd=100"), equalTo(false));

            release.countDown();
            aborter.join(TimeUnit.SECONDS.toMillis(10));
            assertThat("abort() should return once the writes are done", aborter.isAlive(), equalTo(false));

            assertThat("abort() must close the writer's file descriptor", io.openFds, empty());
            int close = io.events.indexOf("close fd=100");
            int lastWrite = io.events.lastIndexOf("pwrite fd=100");
            assertThat("the queued writes must have run", lastWrite, equalTo(interrupted ? 2 : 1));
            assertThat("close must come after the queued writes: " + io.events, lastWrite, lessThan(close));
            if (interrupted) {
                assertThat("the interrupt status must be kept", interruptRestored.get(), equalTo(true));
            }
        }
    }

    private static void addEntry(CompactionEntryLog compactionLog) throws IOException {
        ByteBuf entry = Unpooled.wrappedBuffer(new byte[100]);
        try {
            compactionLog.addEntry(1L, entry);
        } finally {
            entry.release();
        }
    }
}
