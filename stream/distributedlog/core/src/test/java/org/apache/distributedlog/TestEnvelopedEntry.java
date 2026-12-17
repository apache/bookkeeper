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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import java.util.Arrays;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.distributedlog.io.CompressionCodec.Type;
import org.apache.distributedlog.io.LZ4CompressionCodec;
import org.junit.Test;

/**
 * Test cases of {@link EnvelopedEntry#fromEnvelopedBuf}.
 *
 * <p>Note on buffer ownership: {@code fromEnvelopedBuf} consumes its argument. When it
 * throws, it has already released all references, so the caller has nothing to release;
 * when it returns a buffer, the caller owns exactly one reference and must release it
 * once, the same contract {@link EnvelopedEntryReader} relies on.
 */
public class TestEnvelopedEntry {

    private static final int ACTUAL_DATA_LEN = 5;

    /**
     * Builds a version-1 enveloped entry with the given flags and stored lengths,
     * followed by a payload of {@code actualDataLen} bytes.
     */
    private static ByteBuf envelopedEntry(int flags, int originDataLen, int actualDataLen) {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buffer.writeInt(flags);
        buffer.writeInt(originDataLen);
        buffer.writeInt(actualDataLen);
        for (int i = 0; i < actualDataLen; i++) {
            buffer.writeByte(i);
        }
        return buffer;
    }

    @Test(timeout = 20000)
    public void testFromEnvelopedBufRejectsInconsistentLengthForNonLz4Codecs() throws Exception {
        // Codec code 0 is NONE; codes 2 and 3 are unused and fall back to the identity codec. For all
        // of them the stored originDataLen must match the actual payload length. Otherwise a
        // corrupted entry is returned to the caller as if it was valid.
        for (int codecCode = Type.NONE.code(); codecCode <= 3; codecCode++) {
            if (codecCode == Type.LZ4.code()) {
                continue;
            }
            ByteBuf buffer = envelopedEntry(codecCode, ACTUAL_DATA_LEN - 2, ACTUAL_DATA_LEN);
            try {
                ByteBuf result = EnvelopedEntry.fromEnvelopedBuf(buffer, NullStatsLogger.INSTANCE);
                result.release();
                fail("Expected an IOException for codec code " + codecCode
                        + " with inconsistent stored lengths, but the entry was returned as valid");
            } catch (IOException e) {
                // expected: the inconsistent lengths are rejected
            }
        }
    }

    @Test(timeout = 20000)
    public void testFromEnvelopedBufRejectsNegativeOriginDataLenForNonLz4Codecs() throws Exception {
        // A negative originDataLen must be reported as an IOException, not as an unchecked
        // IllegalArgumentException thrown by the identity codec (which NONE and codes 2 and 3
        // all fall back to).
        for (int codecCode = Type.NONE.code(); codecCode <= 3; codecCode++) {
            if (codecCode == Type.LZ4.code()) {
                continue;
            }
            ByteBuf buffer = envelopedEntry(codecCode, -1, ACTUAL_DATA_LEN);
            try {
                ByteBuf result = EnvelopedEntry.fromEnvelopedBuf(buffer, NullStatsLogger.INSTANCE);
                result.release();
                fail("Expected an IOException for codec code " + codecCode
                        + " with a negative originDataLen");
            } catch (IOException e) {
                // expected: the negative length is rejected
            }
        }
    }

    @Test(timeout = 20000)
    public void testFromEnvelopedBufReadsEntryWithUnusedCodecCodeAndConsistentLengths() throws Exception {
        // An entry with an unused codec code and consistent stored lengths is still read through
        // the identity codec; it must stay readable.
        for (int codecCode = 2; codecCode <= 3; codecCode++) {
            ByteBuf buffer = envelopedEntry(codecCode, ACTUAL_DATA_LEN, ACTUAL_DATA_LEN);
            ByteBuf result = EnvelopedEntry.fromEnvelopedBuf(buffer, NullStatsLogger.INSTANCE);
            try {
                assertEquals(ACTUAL_DATA_LEN, result.readableBytes());
                byte[] expected = new byte[ACTUAL_DATA_LEN];
                for (int i = 0; i < ACTUAL_DATA_LEN; i++) {
                    expected[i] = (byte) i;
                }
                byte[] actual = new byte[result.readableBytes()];
                result.readBytes(actual);
                assertArrayEquals(expected, actual);
            } finally {
                ReferenceCountUtil.release(result);
            }
        }
    }

    @Test(timeout = 20000)
    public void testFromEnvelopedBufReadsLz4EntryWithDifferentStoredLengths() throws Exception {
        // The stored lengths differ for the LZ4 codec (originDataLen is the uncompressed length,
        // actualDataLen the compressed one), so the length consistency check must not apply to it.
        byte[] payload = new byte[256];
        Arrays.fill(payload, (byte) 7);
        ByteBuf compressed = LZ4CompressionCodec.of().compress(Unpooled.wrappedBuffer(payload), 0);
        int compressedLen = compressed.readableBytes();
        assertTrue(compressedLen < payload.length);

        ByteBuf buffer = Unpooled.buffer();
        buffer.writeByte(EnvelopedEntry.CURRENT_VERSION);
        buffer.writeInt(Type.LZ4.code());
        buffer.writeInt(payload.length);
        buffer.writeInt(compressedLen);
        buffer.writeBytes(compressed);
        ReferenceCountUtil.release(compressed);

        ByteBuf result = EnvelopedEntry.fromEnvelopedBuf(buffer, NullStatsLogger.INSTANCE);
        try {
            byte[] actual = new byte[result.readableBytes()];
            result.readBytes(actual);
            assertArrayEquals(payload, actual);
        } finally {
            ReferenceCountUtil.release(result);
        }
    }
}
