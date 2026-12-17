/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.distributedlog;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.distributedlog.io.CompressionCodec;
import org.junit.Test;

/**
 * Test Case of {@link EnvelopedEntry}.
 */
public class TestEnvelopedEntry {

    @Test(timeout = 20000)
    public void testCorruptedPayloadLengthFailsWithIOException() throws Exception {
        // A well-formed 13-byte header of a NONE-compressed entry whose stored
        // payload length is larger than the bytes actually present, i.e. an
        // entry truncated or corrupted after the header.
        ByteBuf buf = Unpooled.buffer(EnvelopedEntry.HEADER_LENGTH);
        buf.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buf.writeInt(0); // flags: no compression
        buf.writeInt(0); // originDataLen
        buf.writeInt(100); // actualDataLen: larger than the remaining 0 bytes

        try {
            EnvelopedEntry.fromEnvelopedBuf(buf, NullStatsLogger.INSTANCE);
            fail("Reading an entry with a corrupted payload length should fail with an IOException");
        } catch (IOException e) {
            // expected: the corrupted length must surface as an IOException
        } finally {
            ReferenceCountUtil.release(buf);
        }
    }

    private static void assertFailsWithIOException(ByteBuf buf, String message) {
        try {
            EnvelopedEntry.fromEnvelopedBuf(buf, NullStatsLogger.INSTANCE);
            fail(message);
        } catch (IOException e) {
            // expected
        } finally {
            ReferenceCountUtil.release(buf);
        }
    }

    @Test(timeout = 20000)
    public void testNegativePayloadLengthFailsWithIOException() throws Exception {
        ByteBuf buf = Unpooled.buffer(EnvelopedEntry.HEADER_LENGTH + 4);
        buf.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buf.writeInt(0); // flags: no compression
        buf.writeInt(0); // originDataLen
        buf.writeInt(-1); // actualDataLen: negative
        buf.writeInt(0); // payload bytes
        assertFailsWithIOException(buf,
                "Reading an entry with a negative payload length should fail with an IOException");
    }

    @Test(timeout = 20000)
    public void testTruncatedHeaderFailsWithIOException() throws Exception {
        ByteBuf buf = Unpooled.buffer(EnvelopedEntry.HEADER_LENGTH - 1);
        buf.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buf.writeInt(0); // flags
        buf.writeInt(0); // originDataLen
        buf.writeByte(0); // actualDataLen is truncated
        assertFailsWithIOException(buf, "Reading an entry shorter than the header should fail with an IOException");
    }

    @Test(timeout = 20000)
    public void testHeaderOneByteShortFailsWithIOException() throws Exception {
        // exactly HEADER_LENGTH - 1 bytes written
        ByteBuf buf = Unpooled.buffer(EnvelopedEntry.HEADER_LENGTH - 1);
        buf.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buf.writeInt(0); // flags
        buf.writeInt(0); // originDataLen
        buf.writeBytes(new byte[3]); // actualDataLen is truncated
        assertFailsWithIOException(buf,
                "Reading an entry one byte shorter than the header should fail with an IOException");
    }

    @Test(timeout = 20000)
    public void testHeaderOnlyEntryWithEmptyPayloadIsRead() throws Exception {
        ByteBuf buf = Unpooled.buffer(EnvelopedEntry.HEADER_LENGTH);
        buf.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buf.writeInt(0); // flags: no compression
        buf.writeInt(0); // originDataLen
        buf.writeInt(0); // actualDataLen: empty payload

        ByteBuf result = EnvelopedEntry.fromEnvelopedBuf(buf, NullStatsLogger.INSTANCE);
        try {
            assertEquals(0, result.readableBytes());
        } finally {
            // result shares buf's reference count, so this also releases buf
            ReferenceCountUtil.release(result);
        }
    }

    @Test(timeout = 20000)
    public void testEmptyEntryFailsWithIOException() throws Exception {
        assertFailsWithIOException(Unpooled.EMPTY_BUFFER, "Reading an empty entry should fail with an IOException");
    }

    @Test(timeout = 20000)
    public void testWellFormedEntryIsRead() throws Exception {
        byte[] payload = new byte[] {1, 2, 3, 4};
        ByteBuf buf = Unpooled.buffer(EnvelopedEntry.HEADER_LENGTH + payload.length);
        buf.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buf.writeInt(0); // flags: no compression
        buf.writeInt(payload.length); // originDataLen
        buf.writeInt(payload.length); // actualDataLen
        buf.writeBytes(payload);

        ByteBuf result = EnvelopedEntry.fromEnvelopedBuf(buf, NullStatsLogger.INSTANCE);
        try {
            byte[] read = new byte[result.readableBytes()];
            result.readBytes(read);
            assertArrayEquals(payload, read);
        } finally {
            ReferenceCountUtil.release(result);
        }
    }

    @Test(timeout = 20000)
    public void testEntryWrittenWithUnknownCompressionTypeIsStillRead() throws Exception {
        // A writer whose compressionType is neither "none" nor "lz4" maps to Type.UNKNOWN,
        // whose code -1 gives flags = 3 with an identity-compressed payload. Such entries
        // are readable today and must stay readable.
        byte[] payload = new byte[] {1, 2, 3, 4};
        ByteBuf buf = Unpooled.buffer(EnvelopedEntry.HEADER_LENGTH + payload.length);
        buf.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buf.writeInt(CompressionCodec.Type.UNKNOWN.code() & EnvelopedEntry.COMPRESSION_CODEC_MASK); // flags
        buf.writeInt(payload.length); // originDataLen
        buf.writeInt(payload.length); // actualDataLen
        buf.writeBytes(payload);

        ByteBuf result = EnvelopedEntry.fromEnvelopedBuf(buf, NullStatsLogger.INSTANCE);
        try {
            byte[] read = new byte[result.readableBytes()];
            result.readBytes(read);
            assertArrayEquals(payload, read);
        } finally {
            ReferenceCountUtil.release(result);
        }
    }
}
