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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.bookkeeper.tools.cli.commands.bookie;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.util.EntryFormatter;
import org.apache.bookkeeper.util.LedgerIdFormatter;
import org.junit.jupiter.api.Test;

/**
 * Unit test for {@link FormatUtil}.
 */
class FormatUtilTest {

    private static void format(ByteBuf recBuff, boolean printMsg) throws IOException {
        try {
            FormatUtil.formatEntry(0L, recBuff, printMsg,
                    new LedgerIdFormatter.LongLedgerIdFormatter(), EntryFormatter.STRING_FORMATTER);
        } finally {
            recBuff.release();
        }
    }

    @Test
    void testFormatEntryRejectsRecordShorterThanLedgerIdAndEntryId() {
        // A corrupted record shorter than the 16 bytes of ledgerId + entryId.
        assertThrows(IOException.class, () -> format(Unpooled.wrappedBuffer(new byte[] {0, 0, 0, 4}), false));
        assertThrows(IOException.class, () -> format(Unpooled.buffer().writeLong(1L).writeInt(2), false));
    }

    @Test
    void testFormatEntryRejectsMasterKeyRecordWithoutKeyLength() {
        ByteBuf recBuff = Unpooled.buffer()
                .writeLong(1L)
                .writeLong(BookieImpl.METAENTRY_ID_LEDGER_KEY)
                .writeShort(0);
        assertThrows(IOException.class, () -> format(recBuff, false));
    }

    @Test
    void testFormatEntryRejectsDataRecordWithoutLastAddConfirmed() {
        ByteBuf recBuff = Unpooled.buffer()
                .writeLong(1L)
                .writeLong(0L)
                .writeInt(0);
        assertThrows(IOException.class, () -> format(recBuff, false));
    }

    @Test
    void testFormatEntryRejectsDataRecordWithoutDigest() {
        ByteBuf recBuff = Unpooled.buffer()
                .writeLong(1L)
                .writeLong(0L)
                .writeLong(-1L)
                .writeInt(0);
        assertThrows(IOException.class, () -> format(recBuff, true));
    }

    @Test
    void testFormatEntryAcceptsWellFormedRecords() {
        // Data entry: ledgerId, entryId, lastAddConfirmed, digest, payload.
        assertDoesNotThrow(() -> format(Unpooled.buffer()
                .writeLong(1L).writeLong(0L).writeLong(-1L).writeLong(0L).writeBytes(new byte[] {'a', 'b'}), true));
        // Data entry with an empty payload: exactly the 8 digest bytes remain after the last add confirmed.
        assertDoesNotThrow(() -> format(Unpooled.buffer()
                .writeLong(1L).writeLong(0L).writeLong(-1L).writeLong(0L), true));
        // Without the message option the digest is not read.
        assertDoesNotThrow(() -> format(Unpooled.buffer().writeLong(1L).writeLong(0L).writeLong(-1L), false));
        // Master key record.
        assertDoesNotThrow(() -> format(Unpooled.buffer()
                .writeLong(1L).writeLong(BookieImpl.METAENTRY_ID_LEDGER_KEY).writeInt(1).writeByte(7), false));
        // Master key record with an empty key: exactly the 4 length bytes remain after the entry id.
        assertDoesNotThrow(() -> format(Unpooled.buffer()
                .writeLong(1L).writeLong(BookieImpl.METAENTRY_ID_LEDGER_KEY).writeInt(0), false));
        // Fence record.
        assertDoesNotThrow(() -> format(Unpooled.buffer()
                .writeLong(1L).writeLong(BookieImpl.METAENTRY_ID_FENCE_KEY), false));
    }
}
