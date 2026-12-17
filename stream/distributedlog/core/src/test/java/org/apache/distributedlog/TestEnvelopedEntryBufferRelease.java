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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.distributedlog;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.Test;

/**
 * {@link EnvelopedEntry#fromEnvelopedBuf} takes ownership of the reference
 * handed to it, so it must release that reference exactly once on every
 * path, including failures before the payload slice is taken.
 */
public class TestEnvelopedEntryBufferRelease {

    private static ByteBuf header(byte version, int originDataLen, int actualDataLen) {
        ByteBuf buf = Unpooled.buffer(EnvelopedEntry.HEADER_LENGTH);
        buf.writeByte(version);
        buf.writeInt(0); // flags: no compression
        buf.writeInt(originDataLen);
        buf.writeInt(actualDataLen);
        return buf;
    }

    private static void assertFailsAndReleases(ByteBuf buf) {
        try {
            EnvelopedEntry.fromEnvelopedBuf(buf, NullStatsLogger.INSTANCE);
            fail("Reading a malformed enveloped entry should fail");
        } catch (IOException | IndexOutOfBoundsException expected) {
            // expected
        }
        assertEquals("the handed-over reference must be released exactly once",
                0, buf.refCnt());
    }

    @Test(timeout = 20000)
    public void testVersionMismatchReleasesBuffer() {
        assertFailsAndReleases(header((byte) 0, 0, 0));
    }

    @Test(timeout = 20000)
    public void testTruncatedHeaderReleasesBuffer() {
        ByteBuf buf = Unpooled.buffer(5);
        buf.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buf.writeInt(0);
        assertFailsAndReleases(buf);
    }

    @Test(timeout = 20000)
    public void testPayloadLengthBeyondBufferReleasesBuffer() {
        // The stored payload length runs past the end of the entry, so taking
        // the payload slice (or validating the length) fails.
        assertFailsAndReleases(header(EnvelopedEntry.CURRENT_VERSION, 100, 100));
    }

    @Test(timeout = 20000)
    public void testFailureAfterSliceReleasesBufferExactlyOnce() {
        // NONE codec with inconsistent lengths fails after the slice is taken;
        // the reference must be released once, not twice.
        ByteBuf buf = header(EnvelopedEntry.CURRENT_VERSION, 4, 5);
        buf.writeBytes("hello".getBytes(StandardCharsets.UTF_8));
        assertFailsAndReleases(buf);
    }

    @Test(timeout = 20000)
    public void testWellFormedEntryReleasesBufferExactlyOnce() throws Exception {
        byte[] payload = "hello".getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = header(EnvelopedEntry.CURRENT_VERSION, payload.length, payload.length);
        buf.writeBytes(payload);
        ByteBuf decompressed = EnvelopedEntry.fromEnvelopedBuf(buf, NullStatsLogger.INSTANCE);
        try {
            byte[] actual = new byte[decompressed.readableBytes()];
            decompressed.readBytes(actual);
            assertEquals("hello", new String(actual, StandardCharsets.UTF_8));
        } finally {
            ReferenceCountUtil.release(decompressed);
        }
        assertEquals(0, buf.refCnt());
    }
}
