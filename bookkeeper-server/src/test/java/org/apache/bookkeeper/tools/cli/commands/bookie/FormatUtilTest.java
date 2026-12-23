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
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.util.LedgerIdFormatter;
import org.apache.bookkeeper.util.StringEntryFormatter;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link FormatUtil#formatEntry(long, ByteBuf, boolean, LedgerIdFormatter,
 * org.apache.bookkeeper.util.EntryFormatter)}.
 */
class FormatUtilTest {

    private static final byte[] MASTER_KEY = {0x01, 0x02, 0x03};

    /**
     * A corrupted master key length of 0x7fffffff must be reported as a corrupted record
     * instead of driving a huge allocation.
     */
    @Test
    void testFormatEntryWithHugeMasterKeyLength() {
        assertFormatEntryDoesNotThrow(masterKeyEntry(0x7fffffff));
    }

    /**
     * A negative master key length must be reported as a corrupted record instead of
     * throwing NegativeArraySizeException.
     */
    @Test
    void testFormatEntryWithNegativeMasterKeyLength() {
        assertFormatEntryDoesNotThrow(masterKeyEntry(-1));
    }

    /**
     * A master key length that is one byte more than the bytes left in the record is corrupted.
     */
    @Test
    void testFormatEntryWithMasterKeyLengthBeyondRecord() {
        assertFormatEntryDoesNotThrow(masterKeyEntry(MASTER_KEY.length + 1));
    }

    /**
     * A well-formed master key record is still formatted.
     */
    @Test
    void testFormatEntryWithValidMasterKey() {
        ByteBuf recBuff = masterKeyEntry(MASTER_KEY.length);
        assertFormatEntryDoesNotThrow(recBuff);
        // the whole record, including the master key, was consumed
        assertEquals(0, recBuff.readableBytes());
    }

    private static void assertFormatEntryDoesNotThrow(ByteBuf recBuff) {
        assertDoesNotThrow(() -> FormatUtil.formatEntry(0L, recBuff, false,
                LedgerIdFormatter.LONG_LEDGERID_FORMATTER, new StringEntryFormatter()));
    }

    /**
     * Builds a METAENTRY_ID_LEDGER_KEY record (ledgerId, entryId, masterKeyLen, masterKey)
     * with the given value in the masterKeyLen field and a three-byte master key.
     */
    private static ByteBuf masterKeyEntry(int masterKeyLen) {
        ByteBuf recBuff = Unpooled.buffer();
        recBuff.writeLong(42L);
        recBuff.writeLong(BookieImpl.METAENTRY_ID_LEDGER_KEY);
        recBuff.writeInt(masterKeyLen);
        recBuff.writeBytes(MASTER_KEY);
        return recBuff;
    }
}
