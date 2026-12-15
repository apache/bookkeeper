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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.distributedlog;

import static org.junit.Assert.assertThrows;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import org.apache.distributedlog.io.CompressionCodec;
import org.junit.Test;

/**
 * Test Case of {@link EnvelopedEntry}.
 */
public class TestEnvelopedEntry {

    /**
     * Verifies that reading an entry that declares an invalid decompressed size fails with an
     * IOException instead of allocating the declared amount of memory. A corrupted LZ4 entry can
     * declare a huge decompressed length (e.g. {@link Integer#MAX_VALUE}) while carrying only a
     * few bytes of payload; the reader must reject it as an invalid entry rather than request the
     * declared amount of pooled memory before decompressing. See apache/bookkeeper#5016.
     */
    @Test(timeout = 60000)
    public void testCorruptedEntryWithHugeDeclaredDecompressedSizeThrowsIOException()
            throws Exception {
        byte[] payload = new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF};
        ByteBuf entry = Unpooled.buffer();
        entry.writeByte(EnvelopedEntry.VERSION_ONE);
        entry.writeInt(CompressionCodec.Type.LZ4.code());
        entry.writeInt(Integer.MAX_VALUE);
        entry.writeInt(payload.length);
        entry.writeBytes(payload);
        try {
            assertThrows("An entry declaring an invalid decompressed size should be reported"
                            + " as an IOException",
                    IOException.class,
                    () -> EnvelopedEntry.fromEnvelopedBuf(entry, null));
        } finally {
            // fromEnvelopedBuf may already have released the source buffer (it releases the
            // slice it took from it); only release the entry if it is still held.
            if (entry.refCnt() > 0) {
                ReferenceCountUtil.release(entry);
            }
        }
    }
}