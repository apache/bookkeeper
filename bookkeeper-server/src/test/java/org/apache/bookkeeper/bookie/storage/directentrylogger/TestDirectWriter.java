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
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

import com.google.common.util.concurrent.MoreExecutors;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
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

    /**
     * The DirectWriter constructor opens the file descriptor first and only then acquires a
     * pooled write buffer. If the buffer acquisition fails (for example the waiting thread is
     * interrupted, see apache/bookkeeper#5033), the already-opened descriptor must still be
     * released, otherwise every failure leaks one fd and one buffer of the directory pool.
     */
    @Test
    public void testConstructorClosesFdWhenAcquireFails() throws Exception {
        File ledgerDir = tmpDirs.createNew("ctorFdLeak", "logs");
        RecordingNativeIO io = new RecordingNativeIO();
        ExecutorService executor = MoreExecutors.newDirectExecutorService();
        try (FailingBufferPool buffers = new FailingBufferPool(io)) {
            Assertions.assertThrows(IOException.class, () -> {
                new DirectWriter(1234, logFilename(ledgerDir, 1234), 1 << 24,
                        executor, buffers, io, LOG);
            });
        }
        // every fd the failed constructor opened must have been closed again
        assertThat("DirectWriter leaked fd(s) " + io.leakedFds() + " when its constructor failed",
                io.leakedFds(), empty());
    }

    /**
     * If the header write right after the writer was created fails (here the write executor
     * rejects the task), WriterWithMetadata must close the writer it was handed, as the caller
     * never gets a reference to it.
     */
    @Test
    public void testWriterWithMetadataClosesWriterWhenHeaderWriteFails() throws Exception {
        File ledgerDir = tmpDirs.createNew("headerFdLeak", "logs");
        RecordingNativeIO io = new RecordingNativeIO();
        ExecutorService rejecting = Executors.newSingleThreadExecutor();
        rejecting.shutdown();
        try (CountingBufferPool buffers = new CountingBufferPool(io, 2)) {
            DirectWriter writer = new DirectWriter(1234, logFilename(ledgerDir, 1234), 1 << 24,
                    rejecting, buffers, io, LOG);
            Assertions.assertThrows(RejectedExecutionException.class,
                    () -> new WriterWithMetadata(writer, new EntryLogMetadata(1234), ByteBufAllocator.DEFAULT));
            assertThat("pooled buffer(s) leaked when the header write failed", buffers.outstanding(), equalTo(0));
        }
        assertThat(io.openedFds.size(), equalTo(1));
        assertThat("fd(s) " + io.leakedFds() + " leaked when the header write failed", io.leakedFds(), empty());
    }

    /**
     * writeAt takes a pooled buffer for the copy of the data and hands it to the write task, which
     * returns it to the pool. If the task is never submitted (the executor rejects it) the buffer
     * must be returned right away, otherwise it is lost for the lifetime of the pool.
     */
    @Test
    public void testWriteAtReleasesBufferWhenWriteIsRejected() throws Exception {
        File ledgerDir = tmpDirs.createNew("writeAtRejected", "logs");
        RecordingNativeIO io = new RecordingNativeIO();
        ExecutorService rejecting = Executors.newSingleThreadExecutor();
        rejecting.shutdown();
        ByteBuf data = Unpooled.buffer(Buffer.ALIGNMENT);
        data.writerIndex(Buffer.ALIGNMENT);
        try (CountingBufferPool buffers = new CountingBufferPool(io, 2);
             DirectWriter writer = new DirectWriter(1234, logFilename(ledgerDir, 1234), 1 << 24,
                     rejecting, buffers, io, LOG)) {
            // the writer itself holds one buffer
            assertThat(buffers.outstanding(), equalTo(1));
            Assertions.assertThrows(RejectedExecutionException.class, () -> writer.writeAt(0, data));
            assertThat("pooled buffer leaked when the write was rejected", buffers.outstanding(), equalTo(1));
        } finally {
            data.release();
        }
    }

    /**
     * Allocating the header buffer can fail too (for example direct memory is exhausted). The
     * writer handed to WriterWithMetadata must be closed in that case as well.
     */
    @Test
    public void testWriterWithMetadataClosesWriterWhenHeaderAllocationFails() throws Exception {
        File ledgerDir = tmpDirs.createNew("headerAllocFdLeak", "logs");
        RecordingNativeIO io = new RecordingNativeIO();
        try (BufferPool buffers = new BufferPool(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, 2)) {
            DirectWriter writer = new DirectWriter(1234, logFilename(ledgerDir, 1234),
                    1 << 24, MoreExecutors.newDirectExecutorService(), buffers, io, LOG);
            Assertions.assertThrows(OutOfMemoryError.class,
                    () -> new WriterWithMetadata(writer, new EntryLogMetadata(1234), allocatorFailingOnBuffer()));
        }
        assertThat(io.openedFds.size(), equalTo(1));
        assertThat("fd(s) " + io.leakedFds() + " leaked when the header allocation failed",
                io.leakedFds(), empty());
    }

    /**
     * An allocator that behaves like the default one, except that heap-or-direct
     * {@code buffer(int)} allocations (used for the log header) fail.
     */
    static ByteBufAllocator allocatorFailingOnBuffer() {
        return (ByteBufAllocator) Proxy.newProxyInstance(
                TestDirectWriter.class.getClassLoader(), new Class<?>[] {ByteBufAllocator.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("buffer") && args != null && args.length == 1) {
                        throw new OutOfMemoryError("simulated allocation failure");
                    }
                    try {
                        return method.invoke(ByteBufAllocator.DEFAULT, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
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

    /**
     * A NativeIO that records which descriptors were opened and closed, without touching the
     * filesystem or the JNI library, so the fd lifecycle can be asserted deterministically.
     */
    static class RecordingNativeIO implements NativeIO {
        final List<Integer> openedFds = new ArrayList<>();
        final List<Integer> closedFds = new ArrayList<>();

        List<Integer> leakedFds() {
            List<Integer> leaked = new ArrayList<>(openedFds);
            leaked.removeAll(closedFds);
            return leaked;
        }
        private int nextFd = 100;

        @Override
        public int open(String pathname, int flags, int mode) {
            int fd = nextFd++;
            openedFds.add(fd);
            return fd;
        }

        @Override
        public int close(int fd) {
            closedFds.add(fd);
            return 0;
        }

        @Override
        public int fsync(int fd) {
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
            return count;
        }

        @Override
        public long posix_memalign(int alignment, int size) {
            throw new UnsupportedOperationException("not used by this test");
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
    }

    /**
     * A BufferPool that counts the buffers currently handed out, to assert that none is lost.
     */
    private static class CountingBufferPool extends BufferPool {
        private final AtomicInteger outstanding = new AtomicInteger();

        CountingBufferPool(NativeIO io, int poolSize) throws IOException {
            super(io, ByteBufAllocator.DEFAULT, Buffer.ALIGNMENT, poolSize);
        }

        int outstanding() {
            return outstanding.get();
        }

        @Override
        Buffer acquire() throws IOException {
            Buffer b = super.acquire();
            outstanding.incrementAndGet();
            return b;
        }

        @Override
        void release(Buffer buffer) {
            outstanding.decrementAndGet();
            super.release(buffer);
        }
    }

    /**
     * A BufferPool whose acquire() always fails, simulating the interrupted-waiter case from
     * apache/bookkeeper#5033. release() tolerates a null buffer so that a cleanup path that
     * closes the writer before a buffer was acquired does not mask the original failure.
     */
    private static class FailingBufferPool extends BufferPool {
        FailingBufferPool(NativeIO io) throws IOException {
            super(io, ByteBufAllocator.DEFAULT, 1 << 14, 1);
        }

        @Override
        Buffer acquire() throws IOException {
            throw new IOException("interrupted while acquiring a pooled buffer");
        }

        @Override
        void release(Buffer buffer) {
            if (buffer != null) {
                super.release(buffer);
            }
        }
    }
}
