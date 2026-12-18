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
package org.apache.distributedlog.impl.logsegment;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.distributedlog.DistributedLogConfiguration;
import org.apache.distributedlog.Entry;
import org.apache.distributedlog.LogSegmentMetadata;
import org.junit.Test;

/**
 * Test Case for {@link BKLogSegmentRandomAccessEntryReader}.
 */
public class TestBKLogSegmentRandomAccessEntryReader {

    @Test(timeout = 60000)
    public void testReadCompleteCompletesPromiseAndReleasesBuffersOnUncheckedException() throws Exception {
        LogSegmentMetadata metadata = mock(LogSegmentMetadata.class);
        when(metadata.getEnvelopeEntries()).thenReturn(true);
        when(metadata.getLogSegmentSequenceNumber()).thenReturn(1L);
        when(metadata.getStartSequenceId()).thenReturn(0L);

        BKLogSegmentRandomAccessEntryReader reader =
                new BKLogSegmentRandomAccessEntryReader(metadata, null, new DistributedLogConfiguration());

        CompletableFuture<List<Entry.Reader>> promise = new CompletableFuture<>();

        // an entry whose buffer is shorter than the 13-byte EnvelopedEntry header, so that
        // processReadEntry throws an IndexOutOfBoundsException from EnvelopedEntry.fromEnvelopedBuf.
        // The first byte is the envelope version (CURRENT_VERSION = 1) so that the version check
        // passes and the failure happens on the header read instead of an IOException.
        LedgerEntry truncated = mock(LedgerEntry.class);
        ByteBuf truncatedBuf = Unpooled.wrappedBuffer(new byte[] { 1, 0, 0, 0, 0 });
        when(truncated.getEntryId()).thenReturn(0L);
        when(truncated.getEntryBuffer()).thenReturn(truncatedBuf);

        // an entry after the failed one in the same batch; its buffer must be released as well
        LedgerEntry following = mock(LedgerEntry.class);
        ByteBuf followingBuf = Unpooled.wrappedBuffer(new byte[32]);
        when(following.getEntryId()).thenReturn(1L);
        when(following.getEntryBuffer()).thenReturn(followingBuf);

        Enumeration<LedgerEntry> entries = Collections.enumeration(Arrays.asList(truncated, following));

        Throwable escaped = null;
        try {
            reader.readComplete(BKException.Code.OK, null, entries, promise);
        } catch (Throwable t) {
            escaped = t;
        }

        assertTrue("readComplete must complete the promise returned by readEntries when processReadEntry"
                + " throws an unchecked exception, but the promise was left incomplete"
                + " (the unchecked exception escaped the callback: " + escaped + ")",
                promise.isCompletedExceptionally());
        assertTrue("the unchecked exception must be handled inside readComplete like an IOException,"
                + " but it escaped the callback: " + escaped,
                escaped == null);
        assertEquals("the entry buffers of the entries after the failed one must be released",
                0, followingBuf.refCnt());
    }
}
