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
import static org.hamcrest.Matchers.containsString;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import java.io.IOException;
import org.apache.bookkeeper.bookie.EntryLogMetadata;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * TestWriterWithMetadata.
 */
public class TestWriterWithMetadata {

    /**
     * A log writer whose flush always fails, and which records whether it was closed.
     */
    private static final class FailingFlushLogWriter implements LogWriter {
        private final IOException flushFailure;
        private boolean closed;

        FailingFlushLogWriter(IOException flushFailure) {
            this.flushFailure = flushFailure;
        }

        @Override
        public int logId() {
            return 5678;
        }

        @Override
        public void writeAt(long offset, ByteBuf buf) {
        }

        @Override
        public int writeDelimited(ByteBuf buf) {
            return 0;
        }

        @Override
        public int serializedSize(ByteBuf buf) {
            return buf.readableBytes() + Integer.BYTES;
        }

        @Override
        public long position() {
            return 0;
        }

        @Override
        public void position(long offset) {
        }

        @Override
        public void flush() throws IOException {
            throw flushFailure;
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    @Test
    public void testFinalizeAndCloseClosesWriterWhenFlushFails() throws Exception {
        IOException flushFailure = new IOException("flush failed for test");
        FailingFlushLogWriter writer = new FailingFlushLogWriter(flushFailure);
        WriterWithMetadata writerWithMetadata = new WriterWithMetadata(writer,
                new EntryLogMetadata(5678), ByteBufAllocator.DEFAULT);

        // the failing flush must fail finalizeAndClose, and the original error must be reported
        IOException thrown = Assertions.assertThrows(IOException.class,
                writerWithMetadata::finalizeAndClose);
        assertThat(thrown.getMessage(), containsString("flush failed for test"));

        // the writer must still be closed, so that its file descriptor and its pooled buffer
        // are released even though the final flush failed
        Assertions.assertTrue(writer.closed,
                "Writer.close() was not called after finalizeAndClose failed:"
                        + " the O_DIRECT file descriptor and the pooled buffer leak");
    }
}