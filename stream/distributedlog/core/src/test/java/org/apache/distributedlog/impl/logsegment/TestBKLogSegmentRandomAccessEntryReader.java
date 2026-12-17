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
 * Unless required by applicable law or agreed to in writing
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.distributedlog.impl.logsegment;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.distributedlog.DistributedLogConfiguration;
import org.apache.distributedlog.Entry;
import org.apache.distributedlog.LogSegmentMetadata;
import org.junit.Test;

/**
 * Test Case for {@link BKLogSegmentRandomAccessEntryReader}.
 */
public class TestBKLogSegmentRandomAccessEntryReader {

    private static final byte ENVELOPE_VERSION_ONE = 1;

    /**
     * Builds a valid enveloped entry buffer without compression:
     * version (1 byte) + flags (4 bytes) + decompressed size (4 bytes)
     * + compressed size (4 bytes) + payload.
     */
    private static ByteBuf envelopedEntry(int payloadLen) {
        ByteBuf buf = Unpooled.buffer(13 + payloadLen);
        buf.writeByte(ENVELOPE_VERSION_ONE);
        buf.writeInt(0); // flags: no compression
        buf.writeInt(payloadLen); // original payload size
        buf.writeInt(payloadLen); // actual payload size
        for (int i = 0; i < payloadLen; i++) {
            buf.writeByte(i);
        }
        return buf;
    }

    /**
     * When an entry of a multi-entry read batch fails to build its reader,
     * the readers already built for the earlier entries of the batch must be
     * released, otherwise the buffers they hold are leaked.
     */
    @Test
    public void testReadCompleteReleasesBuiltReadersWhenALaterEntryFails() throws Exception {
        LogSegmentMetadata metadata = mock(LogSegmentMetadata.class);
        when(metadata.getLogSegmentSequenceNumber()).thenReturn(0L);
        when(metadata.getStartSequenceId()).thenReturn(0L);
        when(metadata.getEnvelopeEntries()).thenReturn(true);

        LedgerHandle lh = mock(LedgerHandle.class);
        DistributedLogConfiguration conf = new DistributedLogConfiguration();

        BKLogSegmentRandomAccessEntryReader reader =
                new BKLogSegmentRandomAccessEntryReader(metadata, lh, conf);

        // the first entry of the batch is a valid enveloped entry
        ByteBuf firstEntryBuf = envelopedEntry(5);
        LedgerEntry firstEntry = mock(LedgerEntry.class);
        when(firstEntry.getEntryId()).thenReturn(0L);
        when(firstEntry.getEntryBuffer()).thenReturn(firstEntryBuf);

        // the second entry has an invalid envelope version: buildReader() fails
        // with an IOException
        ByteBuf secondEntryBuf = Unpooled.buffer();
        secondEntryBuf.writeByte(2);
        LedgerEntry secondEntry = mock(LedgerEntry.class);
        when(secondEntry.getEntryId()).thenReturn(1L);
        when(secondEntry.getEntryBuffer()).thenReturn(secondEntryBuf);

        Enumeration<LedgerEntry> entries =
                Collections.enumeration(Lists.newArrayList(firstEntry, secondEntry));
        CompletableFuture<List<Entry.Reader>> promise = new CompletableFuture<>();

        reader.readComplete(BKException.Code.OK, lh, entries, promise);

        // the read fails with the exception of the bad entry
        assertTrue(promise.isCompletedExceptionally());
        try {
            promise.get();
            fail("expected an IOException for the invalid entry");
        } catch (ExecutionException ee) {
            assertTrue("expected an IOException but got " + ee.getCause(),
                    ee.getCause() instanceof IOException);
        }

        // the reader built for the first entry must have been released: the only
        // reference to its entry buffer (besides the one released by readComplete)
        // is held by the dropped reader, so a refCnt of 0 means no leak
        assertEquals("entry buffer of the already built reader was leaked",
                0, firstEntryBuf.refCnt());
    }
}