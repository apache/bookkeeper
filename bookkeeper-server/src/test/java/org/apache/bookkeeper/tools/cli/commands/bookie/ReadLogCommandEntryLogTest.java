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

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.util.concurrent.UncheckedExecutionException;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.IOException;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.bookie.DefaultEntryLogger;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests {@link ReadLogCommand} on entry log files that hold short records.
 */
class ReadLogCommandEntryLogTest {

    private static final long LEDGER_ID = 40L;

    @TempDir
    File ledgerDir;

    private ServerConfiguration conf;

    @BeforeEach
    void setup() throws Exception {
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(ledgerDir));
        conf = TestBKConfiguration.newServerConfiguration();
        conf.setLedgerDirNames(new String[] { ledgerDir.getAbsolutePath() });
    }

    @Test
    void testRecordWithTruncatedEntryIdIsReportedAsIOException() throws Exception {
        long logId = writeEntryLog(Unpooled.buffer().writeLong(LEDGER_ID).writeBytes(new byte[7]));

        assertInvalidRecord(logId, -1L);
        assertInvalidRecord(logId, 0L);
    }

    @Test
    void testRecordWithTruncatedLedgerIdIsReportedAsIOException() throws Exception {
        // The scanner always takes the 8 bytes after the entry size as the ledger id. For a 4-byte record they end
        // with the size of the next entry, so the size of that entry makes them the ledger id that is asked for.
        long logId = writeEntryLog(Unpooled.buffer().writeInt(0), Unpooled.buffer().writeZero((int) LEDGER_ID));

        assertInvalidRecord(logId, -1L);
        assertInvalidRecord(logId, 0L);
    }

    @Test
    void testRecordOfLedgerIdAndEntryIdIsRead() throws Exception {
        long logId = writeEntryLog(
                Unpooled.buffer().writeLong(LEDGER_ID).writeLong(BookieImpl.METAENTRY_ID_FENCE_KEY));

        assertTrue(readLog(logId, -1L));
        assertTrue(readLog(logId, BookieImpl.METAENTRY_ID_FENCE_KEY));
    }

    private void assertInvalidRecord(long logId, long entryId) {
        UncheckedExecutionException e = assertThrows(UncheckedExecutionException.class,
                () -> readLog(logId, entryId));
        assertInstanceOf(IOException.class, e.getCause());
        assertTrue(e.getMessage().startsWith("Invalid record at position "), e.getMessage());
    }

    private boolean readLog(long logId, long entryId) {
        return new ReadLogCommand().apply(conf, new ReadLogCommand.ReadLogFlags()
                .entryLogId(logId)
                .ledgerId(LEDGER_ID)
                .entryId(entryId));
    }

    private long writeEntryLog(ByteBuf... records) throws Exception {
        DefaultEntryLogger entryLogger = new DefaultEntryLogger(conf);
        try {
            long location = 0;
            for (ByteBuf record : records) {
                location = entryLogger.addEntry(LEDGER_ID, record);
            }
            entryLogger.flush();
            return location >> 32;
        } finally {
            entryLogger.close();
        }
    }
}
