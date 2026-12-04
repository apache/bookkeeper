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

import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import org.junit.Test;

/**
 * Tests fatal entry log write handling in {@link InterleavedLedgerStorage}.
 */
public class InterleavedLedgerStorageFatalTest {

    @Test
    public void testFatalWriteFailureIsStickyAcrossFlushAndCheckpoint() throws Exception {
        InterleavedLedgerStorage storage = new InterleavedLedgerStorage();
        DefaultEntryLogger entryLogger = mock(DefaultEntryLogger.class);
        when(entryLogger.addEntry(anyLong(), any(ByteBuf.class), anyBoolean()))
                .thenThrow(new EntryLogWriteException("injected", new IOException("disk error")));
        storage.entryLogger = entryLogger;

        ByteBuf entry = Unpooled.buffer(24);
        try {
            try {
                storage.processEntry(0L, 0L, entry, false);
                fail("processEntry should propagate the fatal write failure");
            } catch (EntryLogWriteException expected) {
                // expected
            }
        } finally {
            entry.release();
        }

        // The sticky failure must abort later flush/checkpoint calls before they can write
        // another entry log or complete a checkpoint. A second flush pins the flush-level
        // guard: without it, the first call clears somethingWritten and the next one returns
        // silently, letting SyncThread complete a checkpoint after the fatal write.
        try {
            storage.flush();
            fail("flush must remain failed after a fatal entry log write");
        } catch (EntryLogWriteException expected) {
            // expected
        }
        try {
            storage.flush();
            fail("later flush must remain failed after a fatal entry log write");
        } catch (EntryLogWriteException expected) {
            // expected
        }
        try {
            storage.checkpoint(CheckpointSource.Checkpoint.MAX);
            fail("checkpoint must remain failed after a fatal entry log write");
        } catch (EntryLogWriteException expected) {
            // expected
        }

        verify(entryLogger, never()).flush();
        verify(entryLogger, never()).checkpoint();
    }
}
