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

import static org.apache.bookkeeper.bookie.storage.directentrylogger.DirectEntryLogger.logFilename;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.bookie.EntryLogMetadata;
import org.apache.bookkeeper.common.util.nativeio.NativeIO;
import org.apache.bookkeeper.common.util.nativeio.NativeIOException;
import org.apache.bookkeeper.common.util.nativeio.NativeIOImpl;
import org.apache.bookkeeper.test.TmpDirs;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

/**
 * TestDirectWriter.
 */
@DisabledOnOs(OS.WINDOWS)
public class TestDirectWriter {
    private static final Logger LOG = Logger.get(TestDirectWriter.class);

    private final TmpDirs tmpDirs = new TmpDirs();
    private final ExecutorService writeExecutor = Executors.newSingleThreadExecutor();

    @AfterEach
    public void cleanup() throws Exception {
        tmpDirs.cleanup();
        writeExecutor.shutdownNow();
    }

    @Test
    public void testWriteAtAlignment() throws Exception {
        File ledgerDir = tmpDirs.createNew("writeAlignment", "logs");
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 8);
                 LogWriter writer = new DirectWriter(5678, logFilename(ledgerDir, 5678),
                         1 << 24, writeExecutor,
                         buffers, new NativeIOImpl(), LOG)) {
                ByteBuf bb = Unpooled.buffer(Buffer.ALIGNMENT);
                TestBuffer.fillByteBuf(bb, 0xdededede);
                writer.writeAt(1234, bb);
                writer.flush();
            }
        });
    }

    @Test
    public void testWriteAlignmentSize() throws Exception {
        File ledgerDir = tmpDirs.createNew("writeAlignment", "logs");
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 8);
                 LogWriter writer = new DirectWriter(5678, logFilename(ledgerDir, 5678), 1 << 24, writeExecutor,
                         buffers, new NativeIOImpl(), LOG)) {
                ByteBuf bb = Unpooled.buffer(123);
                TestBuffer.fillByteBuf(bb, 0xdededede);
                writer.writeAt(0, bb);
                writer.flush();
            }
        });
    }

    @Test
    public void testWriteAlignedNotAtStart() throws Exception {
        File ledgerDir = tmpDirs.createNew("writeAlignment", "logs");
        try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 8);
             LogWriter writer = new DirectWriter(5678, logFilename(ledgerDir, 5678), 1 << 24, writeExecutor,
                                                 buffers, new NativeIOImpl(), LOG)) {
            ByteBuf bb = Unpooled.buffer(Buffer.ALIGNMENT);
            TestBuffer.fillByteBuf(bb, 0xdededede);
            writer.writeAt(Buffer.ALIGNMENT * 2, bb);
            writer.flush();
        }
    }


    @Test
    public void testFlushingWillWaitForBuffer() throws Exception {
        File ledgerDir = tmpDirs.createNew("writeFailFailsFlush", "logs");
        try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT,
                Buffer.ALIGNMENT, 1); // only one buffer available, so we can't flush in bg
             LogWriter writer = new DirectWriter(5678, logFilename(ledgerDir, 5678), 1 << 24, writeExecutor,
                                                 buffers, new NativeIOImpl(), LOG)) {
            ByteBuf bb = Unpooled.buffer(Buffer.ALIGNMENT / 2);
            TestBuffer.fillByteBuf(bb, 0xdededede);
            writer.writeDelimited(bb);
            writer.flush();
        }
    }

    @Test
    public void testWriteFailFailsFlush() throws Exception {
        File ledgerDir = tmpDirs.createNew("writeFailFailsFlush", "logs");
        NativeIO io = new NativeIOImpl() {
            boolean failed = false;
            @Override
            public int pwrite(int fd, long pointer, int count, long offset) throws NativeIOException {
                synchronized (this) {
                    if (!failed) {
                        failed = true;
                        throw new NativeIOException("fail for test");
                    }
                }
                return super.pwrite(fd, pointer, count, offset);
            }
        };
        Assertions.assertThrows(IOException.class, () -> {
            try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 8);
                 LogWriter writer = new DirectWriter(5678, logFilename(ledgerDir, 5678), 1 << 24, writeExecutor,
                         buffers, io, LOG)) {
                for (int i = 0; i < 10; i++) {
                    ByteBuf bb = Unpooled.buffer(Buffer.ALIGNMENT / 2);
                    TestBuffer.fillByteBuf(bb, 0xdededede);
                    writer.writeDelimited(bb);
                }
                writer.flush();
            }
        });
    }

    @Test
    public void testWriteAtFailFailsFlush() throws Exception {
        File ledgerDir = tmpDirs.createNew("writeAtFailFailsFlush", "logs");
        NativeIO io = new NativeIOImpl() {
            boolean failed = false;
            @Override
            public int pwrite(int fd, long pointer, int count, long offset) throws NativeIOException {
                synchronized (this) {
                    if (!failed) {
                        failed = true;
                        throw new NativeIOException("fail for test");
                    }
                }
                return super.pwrite(fd, pointer, count, offset);
            }
        };
        Assertions.assertThrows(IOException.class, () -> {
            try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, 1 << 14, 8);
                 LogWriter writer = new DirectWriter(5678, logFilename(ledgerDir, 5678), 1 << 24, writeExecutor,
                         buffers, io, LOG)) {
                ByteBuf bb = Unpooled.buffer(Buffer.ALIGNMENT);
                TestBuffer.fillByteBuf(bb, 0xdededede);
                writer.writeAt(0, bb);
                writer.flush();
            }
        });
    }

    /**
     * A NativeIO that does not touch the file system, whose fsync always fails and which counts
     * the file descriptors that are closed.
     */
    private static class FailingFsyncNativeIO implements NativeIO {
        final AtomicInteger closeCount = new AtomicInteger();

        @Override
        public int open(String pathname, int flags, int mode) {
            return 42;
        }

        @Override
        public int fsync(int fd) throws NativeIOException {
            throw new NativeIOException("fsync fail for test");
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
        public int pwrite(int fd, long pointer, int count, long offset) throws NativeIOException {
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
            return 0;
        }

        @Override
        public long pread(int fd, long pointer, long size, long offset) {
            return 0;
        }

        @Override
        public int close(int fd) {
            closeCount.incrementAndGet();
            return 0;
        }
    }

    @Test
    public void testCloseReleasesFdAndBufferWhenFlushFails() throws Exception {
        FailingFsyncNativeIO io = new FailingFsyncNativeIO();
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 1)) {
            LogWriter writer = new DirectWriter(5678, "unused-file", 1 << 24, writeExecutor,
                    buffers, io, LOG);
            ByteBuf bb = Unpooled.buffer(Buffer.ALIGNMENT / 2);
            TestBuffer.fillByteBuf(bb, 0xdededede);
            writer.writeDelimited(bb);

            // the data is still buffered, so close has to flush it, and the flush fails
            IOException thrown = Assertions.assertThrows(IOException.class, writer::close);
            assertThat(thrown.getMessage().contains("fsync fail for test"), equalTo(true));

            // the file descriptor is closed and the only buffer of the pool is back in it
            assertThat(io.closeCount.get(), equalTo(1));
            Assertions.assertTimeoutPreemptively(Duration.ofSeconds(10), () -> buffers.acquire());
        }
    }

    /**
     * A NativeIO whose first writes fail, and whose next write stays pending until the file
     * descriptor is closed, or for one second when close waits for the write. It records how many
     * writes were finished when the file descriptor was closed.
     */
    private static class PendingWriteNativeIO extends FailingFsyncNativeIO {
        final CountDownLatch startWrites = new CountDownLatch(1);
        final CountDownLatch closed = new CountDownLatch(1);
        final AtomicInteger finishedWrites = new AtomicInteger();
        final int failingWrites;
        volatile int finishedWritesAtClose = -1;

        PendingWriteNativeIO(int failingWrites) {
            this.failingWrites = failingWrites;
        }

        @Override
        public int pwrite(int fd, long pointer, int count, long offset) throws NativeIOException {
            Uninterruptibles.awaitUninterruptibly(startWrites);
            try {
                if (finishedWrites.get() < failingWrites) {
                    throw new NativeIOException("pwrite fail for test");
                }
                Uninterruptibles.awaitUninterruptibly(closed, 1, TimeUnit.SECONDS);
                return count;
            } finally {
                finishedWrites.incrementAndGet();
            }
        }

        @Override
        public int close(int fd) {
            finishedWritesAtClose = finishedWrites.get();
            closed.countDown();
            return super.close(fd);
        }
    }

    private static ByteBuf filledByteBuf(int size) {
        ByteBuf bb = Unpooled.buffer(size);
        TestBuffer.fillByteBuf(bb, 0xdededede);
        return bb;
    }

    private static void assertBuffersReleased(BufferPool buffers, int count) {
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            for (int i = 0; i < count; i++) {
                buffers.acquire();
            }
        });
    }

    @Test
    public void testCloseWaitsForPendingWritesWhenFlushFails() throws Exception {
        PendingWriteNativeIO io = new PendingWriteNativeIO(1);
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 3)) {
            LogWriter writer = new DirectWriter(5678, "unused-file", 1 << 24, writeExecutor,
                    buffers, io, LOG);
            writer.writeAt(0, filledByteBuf(Buffer.ALIGNMENT));
            writer.writeAt(Buffer.ALIGNMENT, filledByteBuf(Buffer.ALIGNMENT));
            io.startWrites.countDown();

            // the flush stops at the first write, which failed, while the second one is pending
            Assertions.assertThrows(IOException.class, writer::flush);
            writer.close();

            assertThat(io.finishedWritesAtClose, equalTo(2));
            assertThat(io.closeCount.get(), equalTo(1));
            assertBuffersReleased(buffers, 3);
        }
    }

    @Test
    public void testCloseWaitsForPendingWritesWhenFlushIsInterrupted() throws Exception {
        PendingWriteNativeIO io = new PendingWriteNativeIO(0);
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 2)) {
            LogWriter writer = new DirectWriter(5678, "unused-file", 1 << 24, writeExecutor,
                    buffers, io, LOG);
            writer.writeAt(0, filledByteBuf(Buffer.ALIGNMENT));
            io.startWrites.countDown();

            boolean interrupted;
            Thread.currentThread().interrupt();
            try {
                Assertions.assertThrows(IOException.class, writer::flush);
                writer.close();
            } finally {
                interrupted = Thread.interrupted();
            }

            assertThat(io.finishedWritesAtClose, equalTo(1));
            assertThat(interrupted, equalTo(true));
            assertThat(io.closeCount.get(), equalTo(1));
            assertBuffersReleased(buffers, 2);
        }
    }

    @Test
    public void testCloseWhenFlushFailsWithoutActiveBuffer() throws Exception {
        PendingWriteNativeIO io = new PendingWriteNativeIO(1);
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 2)) {
            LogWriter writer = new DirectWriter(5678, "unused-file", 1 << 24, writeExecutor,
                    buffers, io, LOG);
            writer.writeAt(0, filledByteBuf(Buffer.ALIGNMENT));
            // let the write fail only now, because writeAt reports a write that has already failed
            io.startWrites.countDown();
            // wait until the write has failed
            writeExecutor.submit(() -> { }).get();
            writer.writeDelimited(filledByteBuf(Buffer.ALIGNMENT / 2));

            // the flush hands the active buffer to the executor, and then fails because of the
            // first write before it acquires another buffer
            Assertions.assertThrows(IOException.class, writer::flush);
            writer.close();

            assertThat(io.finishedWritesAtClose, equalTo(2));
            assertThat(io.closeCount.get(), equalTo(1));
            assertBuffersReleased(buffers, 2);
        }
    }

    @Test
    public void testFinalizeAndCloseReportsWriteFailureRepeatedByClose() throws Exception {
        AtomicInteger writeCount = new AtomicInteger();
        FailingFsyncNativeIO io = new FailingFsyncNativeIO() {
            @Override
            public int fsync(int fd) {
                return 0;
            }

            @Override
            public int pwrite(int fd, long pointer, int count, long offset) throws NativeIOException {
                // the first write is the empty header, the next ones belong to the metadata
                if (writeCount.incrementAndGet() > 1) {
                    throw new NativeIOException("pwrite fail for test");
                }
                return count;
            }
        };
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 2)) {
            // the direct executor makes writeAt see the failure of its own write
            LogWriter writer = new DirectWriter(5678, "unused-file", 1 << 24,
                    MoreExecutors.newDirectExecutorService(), buffers, io, LOG);
            EntryLogMetadata metadata = new EntryLogMetadata(5678);
            metadata.addLedgerSize(1, 1234);
            WriterWithMetadata writerWithMetadata = new WriterWithMetadata(writer, metadata,
                    ByteBufAllocator.DEFAULT);

            // writing the final header fails while the ledgers map is still buffered, so close
            // flushes again and fails with the same exception
            IOException thrown = Assertions.assertThrows(IOException.class,
                    writerWithMetadata::finalizeAndClose);
            assertThat(thrown.getMessage().contains("Write error"), equalTo(true));

            assertThat(io.closeCount.get(), equalTo(1));
            assertBuffersReleased(buffers, 2);
        }
    }

    @Test
    public void testWriteWithPadding() throws Exception {
        File ledgerDir = tmpDirs.createNew("paddingWrite", "logs");
        try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, 1 << 14, 8);
             LogWriter writer = new DirectWriter(5678, logFilename(ledgerDir, 5678), 1 << 24, writeExecutor,
                                                 buffers, new NativeIOImpl(), LOG)) {
            ByteBuf bb = Unpooled.buffer(Buffer.ALIGNMENT);
            TestBuffer.fillByteBuf(bb, 0xdededede);
            bb.writerIndex(123);
            writer.writeDelimited(bb);
            writer.flush();
        }

        ByteBuf contents = readIntoByteBuf(ledgerDir, 5678);
        assertThat(contents.readInt(), equalTo(123));
        for (int i = 0; i < 123; i++) {
            assertThat(contents.readByte(), equalTo((byte) 0xde));
        }
        for (int i = 0; i < Buffer.ALIGNMENT - (123 + Integer.BYTES); i++) {
            assertThat(contents.readByte(), equalTo(Buffer.PADDING_BYTE));
        }
        while (contents.isReadable()) {
            assertThat((int) contents.readByte(), equalTo(0));
        }
    }

    @Test
    public void testWriteBlocksFlush() throws Exception {
        ExecutorService flushExecutor = Executors.newSingleThreadExecutor();
        try {
            File ledgerDir = tmpDirs.createNew("blockWrite", "logs");
            try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, 1 << 14, 8);
                 LogWriter writer = new DirectWriter(1234, logFilename(ledgerDir, 1234),
                                                     1 << 24, writeExecutor,
                                                     buffers, new NativeIOImpl(), LOG)) {
                CompletableFuture<?> blocker = new CompletableFuture<>();
                writeExecutor.submit(() ->  {
                        blocker.join();
                        return null;
                    });
                ByteBuf bb = Unpooled.buffer(4096);
                TestBuffer.fillByteBuf(bb, 0xdeadbeef);
                writer.writeAt(0, bb);
                Future<?> f = flushExecutor.submit(() -> {
                        writer.flush();
                        return null;
                    });
                Thread.sleep(100);
                assertThat(f.isDone(), equalTo(false));
                blocker.complete(null);
                f.get();
            }
            ByteBuf contents = readIntoByteBuf(ledgerDir, 1234);
            for (int i = 0; i < 4096 / Integer.BYTES; i++) {
                assertThat(contents.readInt(), equalTo(0xdeadbeef));
            }
            if (contents.readableBytes() > 0) { // linux-only: fallocate will preallocate file
                while (contents.isReadable()) {
                    assertThat((int) contents.readByte(), equalTo(0));
                }
            }
        } finally {
            flushExecutor.shutdown();
        }
    }

    @Test
    public void testFailsToOpen() throws Exception {
        File ledgerDir = tmpDirs.createNew("failOpen", "logs");
        ledgerDir.delete();

        try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, 1 << 14, 8)) {
            Assertions.assertThrows(IOException.class, () -> {
                new DirectWriter(1234, logFilename(ledgerDir, 1234),
                        1 << 30, MoreExecutors.newDirectExecutorService(),
                        buffers, new NativeIOImpl(), LOG);
            });
        }
    }

    @Test
    public void fallocateNotAvailable() throws Exception {
        File ledgerDir = tmpDirs.createNew("fallocUnavailable", "logs");
        NativeIO nativeIO = new NativeIOImpl() {
                @Override
                public int fallocate(int fd, int mode, long offset, long len)
                        throws NativeIOException {
                    throw new NativeIOException("pretending I'm a mac");
                }
            };
        try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, 1 << 14, 8);
             LogWriter writer = new DirectWriter(3456, logFilename(ledgerDir, 3456),
                                                 1 << 24, writeExecutor,
                                                 buffers, nativeIO, LOG)) {
            ByteBuf bb = Unpooled.buffer(Buffer.ALIGNMENT);
            TestBuffer.fillByteBuf(bb, 0xdeadbeef);

            writer.writeAt(0, bb);
            writer.flush();
        }

        // should be 0xdeadbeef until the end of the file
        ByteBuf contents = readIntoByteBuf(ledgerDir, 3456);
        assertThat(contents.readableBytes(), equalTo(Buffer.ALIGNMENT));
        while (contents.isReadable()) {
            assertThat(contents.readInt(), equalTo(0xdeadbeef));
        }
    }

    @Test
    public void testWriteAtIntLimit() throws Exception {
        File ledgerDir = tmpDirs.createNew("intLimit", "logs");

        try (BufferPool buffers = new BufferPool(new NativeIOImpl(), ByteBufAllocator.DEFAULT, 1 << 14, 8);
             LogWriter writer = new DirectWriter(3456, logFilename(ledgerDir, 3456),
                                                 (long) Integer.MAX_VALUE + (Buffer.ALIGNMENT * 100),
                                                 writeExecutor,
                                                 buffers, new NativeIOImpl(), LOG)) {
            ByteBuf b1 = Unpooled.buffer(Buffer.ALIGNMENT - (Integer.BYTES * 2) - 1);
            TestBuffer.fillByteBuf(b1, 0xdeadbeef);

            long finalSeekablePosition = Integer.MAX_VALUE & ~(Buffer.ALIGNMENT - 1);
            writer.position(finalSeekablePosition);
            long offset = writer.writeDelimited(b1);
            assertThat(offset, equalTo(finalSeekablePosition + Integer.BYTES));
            assertThat(writer.position(), equalTo((long) Integer.MAX_VALUE - Integer.BYTES));

            offset = writer.writeDelimited(b1);
            assertThat(offset, equalTo((long) Integer.MAX_VALUE));

            writer.flush();

            try {
                writer.writeDelimited(b1);
                Assertions.fail("Shouldn't be possible, we've gone past MAX_INT");
            } catch (IOException ioe) {
                // expected
            }
        }

    }

    static ByteBuf readIntoByteBuf(File directory, int logId) throws Exception {
        byte[] bytes = new byte[1024];
        File file = new File(DirectEntryLogger.logFilename(directory, logId));
        LOG.info().attr("filename", file.toString()).log("Reading log file");
        ByteBuf byteBuf = Unpooled.buffer((int) file.length());
        try (FileInputStream is = new FileInputStream(file)) {
            int bytesRead = is.read(bytes);
            while (bytesRead > 0) {
                byteBuf.writeBytes(bytes, 0, bytesRead);
                bytesRead = is.read(bytes);
            }
        }

        assertThat(byteBuf.readableBytes(), equalTo((int) file.length()));
        return byteBuf;
    }
}
