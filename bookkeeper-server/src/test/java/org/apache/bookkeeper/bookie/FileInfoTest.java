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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link FileInfo}.
 */
public class FileInfoTest {

    /**
     * {@link FileChannel#transferTo} may transfer fewer bytes than requested. When that happens the
     * copy loop in {@code moveToNewLocation} must only ask for the remaining bytes on each call.
     * Asking for the full {@code size} every time lets a later call copy past the requested range
     * when the source file holds more than {@code size} bytes, so more than {@code size} bytes end
     * up at the new location.
     */
    @Test
    public void testTransferFullyCopiesExactlyRequestedSizeOnPartialTransfer() throws Exception {
        long size = 100;
        // The source channel is larger than the range we want to copy.
        long sourceLength = 1000;

        FileChannel src = mock(FileChannel.class);
        FileChannel dst = mock(FileChannel.class);

        AtomicLong totalTransferred = new AtomicLong(0);
        // Simulate a channel that transfers at most 30 bytes per call, but never more than the
        // count requested and never past the end of the (larger) source file.
        when(src.transferTo(anyLong(), anyLong(), any(WritableByteChannel.class)))
                .thenAnswer(invocation -> {
                    long position = invocation.getArgument(0);
                    long count = invocation.getArgument(1);
                    long available = sourceLength - position;
                    long chunk = Math.min(Math.min(count, available), 30L);
                    totalTransferred.addAndGet(chunk);
                    return chunk;
                });

        FileInfo.transferFully(src, dst, size, new File("new.idx.rloc"));

        assertEquals(size, totalTransferred.get(), "exactly size bytes must be copied");
    }

    /**
     * A zero-length copy must complete without touching the source channel or throwing.
     */
    @Test
    public void testTransferFullyWithZeroSizeDoesNothing() throws Exception {
        FileChannel src = mock(FileChannel.class);
        FileChannel dst = mock(FileChannel.class);

        FileInfo.transferFully(src, dst, 0, new File("new.idx.rloc"));

        assertTrue(true);
    }

    /**
     * {@code FileInfo#close(true)} marks the file info as closed before releasing anything, so when
     * the header flush fails the exception skips {@code fc.close()} and every later close() returns
     * at the first isClosed check. The file channel must be closed even when the header flush fails.
     */
    @Test
    public void testCloseClosesFileChannelWhenFlushHeaderFails() throws Exception {
        File lf = File.createTempFile("ledger-index", ".idx");
        lf.deleteOnExit();
        FileInfo fileInfo = new FileInfo(lf, new byte[0], FileInfo.CURRENT_HEADER_VERSION);

        // Install a channel whose writes fail, and mark the header as dirty so that close(true)
        // flushes the header.
        WriteFailingFileChannel failingChannel = new WriteFailingFileChannel();
        Field fcField = FileInfo.class.getDeclaredField("fc");
        fcField.setAccessible(true);
        fcField.set(fileInfo, failingChannel);
        Field needFlushHeaderField = FileInfo.class.getDeclaredField("needFlushHeader");
        needFlushHeaderField.setAccessible(true);
        needFlushHeaderField.setBoolean(fileInfo, true);

        // The header write failure must reach the caller of close(true) ...
        IOException thrown = assertThrows(IOException.class, () -> fileInfo.close(true));
        assertEquals(WriteFailingFileChannel.WRITE_FAILURE_MESSAGE, thrown.getMessage());

        // ... but the file channel must be closed anyway. Otherwise it stays open for the life of
        // the process, because isClosed is already true and every later close() returns at the
        // first check.
        assertFalse(failingChannel.isOpen(),
                "the file channel must be closed even when the header flush fails");
        assertNull(fcField.get(fileInfo));
    }

    /**
     * When the header flush fails and releasing the channel fails as well, the caller still sees the
     * header write failure, and the release failure is kept as a suppressed exception.
     */
    @Test
    public void testCloseKeepsFlushHeaderFailureWhenChannelCloseFails() throws Exception {
        File lf = File.createTempFile("ledger-index", ".idx");
        lf.deleteOnExit();
        FileInfo fileInfo = new FileInfo(lf, new byte[0], FileInfo.CURRENT_HEADER_VERSION);

        WriteFailingFileChannel failingChannel = new WriteFailingFileChannel();
        failingChannel.failClose = true;
        Field fcField = FileInfo.class.getDeclaredField("fc");
        fcField.setAccessible(true);
        fcField.set(fileInfo, failingChannel);
        Field needFlushHeaderField = FileInfo.class.getDeclaredField("needFlushHeader");
        needFlushHeaderField.setAccessible(true);
        needFlushHeaderField.setBoolean(fileInfo, true);

        IOException thrown = assertThrows(IOException.class, () -> fileInfo.close(true));
        assertEquals(WriteFailingFileChannel.WRITE_FAILURE_MESSAGE, thrown.getMessage());
        assertEquals(1, thrown.getSuppressed().length);
        assertEquals(WriteFailingFileChannel.CLOSE_FAILURE_MESSAGE, thrown.getSuppressed()[0].getMessage());
        assertNull(fcField.get(fileInfo));
    }

    /**
     * Same as above when releasing the channel fails with an unchecked exception: the caller must
     * still see the header write failure.
     */
    @Test
    public void testCloseKeepsFlushHeaderFailureWhenChannelCloseThrowsRuntimeException() throws Exception {
        File lf = File.createTempFile("ledger-index", ".idx");
        lf.deleteOnExit();
        FileInfo fileInfo = new FileInfo(lf, new byte[0], FileInfo.CURRENT_HEADER_VERSION);

        WriteFailingFileChannel failingChannel = new WriteFailingFileChannel();
        failingChannel.failCloseWithRuntimeException = true;
        Field fcField = FileInfo.class.getDeclaredField("fc");
        fcField.setAccessible(true);
        fcField.set(fileInfo, failingChannel);
        Field needFlushHeaderField = FileInfo.class.getDeclaredField("needFlushHeader");
        needFlushHeaderField.setAccessible(true);
        needFlushHeaderField.setBoolean(fileInfo, true);

        IOException thrown = assertThrows(IOException.class, () -> fileInfo.close(true));
        assertEquals(WriteFailingFileChannel.WRITE_FAILURE_MESSAGE, thrown.getMessage());
        assertEquals(1, thrown.getSuppressed().length);
        assertEquals(WriteFailingFileChannel.CLOSE_FAILURE_MESSAGE, thrown.getSuppressed()[0].getMessage());
        assertNull(fcField.get(fileInfo));
    }

    /**
     * A file channel whose writes always fail, to simulate a disk error while {@code FileInfo}
     * flushes the ledger index header.
     */
    private static class WriteFailingFileChannel extends FileChannel {

        static final String WRITE_FAILURE_MESSAGE = "simulated disk failure while writing the header";
        static final String CLOSE_FAILURE_MESSAGE = "simulated disk failure while closing the channel";

        boolean failClose;
        boolean failCloseWithRuntimeException;

        @Override
        public int write(ByteBuffer src) throws IOException {
            throw new IOException(WRITE_FAILURE_MESSAGE);
        }

        @Override
        public FileChannel position(long position) {
            return this;
        }

        @Override
        protected void implCloseChannel() throws IOException {
            if (failCloseWithRuntimeException) {
                throw new IllegalStateException(CLOSE_FAILURE_MESSAGE);
            }
            if (failClose) {
                throw new IOException(CLOSE_FAILURE_MESSAGE);
            }
        }

        @Override
        public int read(ByteBuffer dst) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long read(ByteBuffer[] dsts, int offset, int length) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long position() throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long size() throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileChannel truncate(long size) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void force(boolean metaData) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long transferFrom(ReadableByteChannel src, long position, long count) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public int write(ByteBuffer src, long position) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileLock lock(long position, long size, boolean shared) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileLock tryLock(long position, long size, boolean shared) throws IOException {
            throw new UnsupportedOperationException();
        }
    }
}
