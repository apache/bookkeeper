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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks.WriteCallback;
import org.apache.bookkeeper.proto.checksum.DigestManager;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verify that the state kept in the ledger index header (the fence bit and the explicit LAC) is on disk before the
 * journal records that could restore it are skipped by the last log mark.
 */
public class LedgerHeaderFlushTest {

    private static final byte[] MASTER_KEY = "masterKey".getBytes(UTF_8);
    private static final long LEDGER = 1L;
    private static final long OTHER_LEDGER = 2L;

    @TempDir
    Path testDir;

    private BookieImpl bookie;

    @AfterEach
    public void teardown() {
        if (bookie != null) {
            bookie.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(classes = {SortedLedgerStorage.class, InterleavedLedgerStorage.class})
    public void testFenceAfterFlushSurvivesRestart(Class<? extends LedgerStorage> storageClass) throws Exception {
        startBookie(storageClass, "bookie");
        addEntry(LEDGER, 0);
        flush();

        // nothing is written between the fence and the shutdown
        fence(LEDGER);
        bookie.shutdown();

        startBookie(storageClass, "bookie");
        assertFenced(LEDGER, 1);
    }

    @ParameterizedTest
    @ValueSource(classes = {SortedLedgerStorage.class, InterleavedLedgerStorage.class})
    public void testFenceOnLedgerWithoutEntriesSurvivesRestart(Class<? extends LedgerStorage> storageClass)
            throws Exception {
        startBookie(storageClass, "bookie");
        fence(LEDGER);
        addEntry(OTHER_LEDGER, 0);
        bookie.shutdown();

        startBookie(storageClass, "bookie");
        assertFenced(LEDGER, 0);
    }

    @ParameterizedTest
    @ValueSource(classes = {SortedLedgerStorage.class, InterleavedLedgerStorage.class})
    public void testReplayedFenceSurvivesNextRestart(Class<? extends LedgerStorage> storageClass) throws Exception {
        startBookie(storageClass, "bookie");
        addEntry(LEDGER, 0);
        flush();
        fence(LEDGER);
        // the files as a killed process would leave them: the fence is in the journal only
        FileUtils.copyDirectory(dir("bookie"), dir("killed"));
        bookie.shutdown();

        // the fence is replayed from the journal, and the flush that follows moves the last log mark past it
        startBookie(storageClass, "killed");
        assertTrue(bookie.getLedgerStorage().isFenced(LEDGER));
        bookie.shutdown();

        startBookie(storageClass, "killed");
        assertFenced(LEDGER, 1);
    }

    @ParameterizedTest
    @ValueSource(classes = {SortedLedgerStorage.class, InterleavedLedgerStorage.class})
    public void testExplicitLacAfterFlushSurvivesRestart(Class<? extends LedgerStorage> storageClass)
            throws Exception {
        startBookie(storageClass, "bookie");
        addEntry(LEDGER, 0);
        flush();

        setExplicitLac(LEDGER, 0);
        bookie.shutdown();

        startBookie(storageClass, "bookie");
        assertExplicitLac(LEDGER, 0);
    }

    /**
     * After a restart, an explicit LAC can be the first access to the index file. The header that is read from the file
     * must not replace it.
     */
    @ParameterizedTest
    @ValueSource(classes = {SortedLedgerStorage.class, InterleavedLedgerStorage.class})
    public void testExplicitLacRightAfterRestartSurvivesNextRestart(Class<? extends LedgerStorage> storageClass)
            throws Exception {
        startBookie(storageClass, "bookie");
        addEntry(LEDGER, 0);
        setExplicitLac(LEDGER, 0);
        bookie.shutdown();

        startBookie(storageClass, "bookie");
        setExplicitLac(LEDGER, 1);
        bookie.shutdown();

        startBookie(storageClass, "bookie");
        assertExplicitLac(LEDGER, 1);
    }

    private File dir(String name) {
        return testDir.resolve(name).toFile();
    }

    private void startBookie(Class<? extends LedgerStorage> storageClass, String dirName) throws Exception {
        File current = BookieImpl.getCurrentDirectory(dir(dirName));
        BookieImpl.checkDirectoryStructure(current);
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setLedgerStorageClass(storageClass.getName());
        conf.setJournalDirsName(new String[] {dir(dirName).getPath()});
        conf.setLedgerDirNames(new String[] {dir(dirName).getPath()});
        bookie = new TestBookieImpl(conf);
        bookie.start();
    }

    private void flush() throws Exception {
        bookie.syncThread.requestFlush().get();
    }

    private void fence(long ledgerId) throws Exception {
        assertTrue(bookie.fenceLedger(ledgerId, MASTER_KEY).get(30, TimeUnit.SECONDS));
    }

    private void addEntry(long ledgerId, long entryId) throws Exception {
        CompletableFuture<Integer> written = new CompletableFuture<>();
        bookie.addEntry(createEntry(ledgerId, entryId), false, complete(written), null, MASTER_KEY);
        assertEquals(0, written.get(30, TimeUnit.SECONDS));
    }

    private void setExplicitLac(long ledgerId, long lac) throws Exception {
        CompletableFuture<Integer> written = new CompletableFuture<>();
        bookie.setExplicitLac(createExplicitLac(ledgerId, lac), complete(written), null, MASTER_KEY);
        assertEquals(0, written.get(30, TimeUnit.SECONDS));
    }

    private void assertExplicitLac(long ledgerId, long lac) throws Exception {
        // the header is read on the first access that needs it, which getExplicitLac does not trigger
        bookie.getLedgerStorage().readMasterKey(ledgerId);
        ByteBuf explicitLac = bookie.getExplicitLac(ledgerId);
        assertNotNull(explicitLac);
        assertEquals(ledgerId, explicitLac.readLong());
        assertEquals(lac, explicitLac.readLong());
    }

    private void assertFenced(long ledgerId, long entryId) throws Exception {
        assertThrows(BookieException.LedgerFencedException.class, () -> addEntry(ledgerId, entryId));
    }

    private static WriteCallback complete(CompletableFuture<Integer> future) {
        return (rc, ledgerId, entryId, addr, ctx) -> future.complete(rc);
    }

    private static ByteBuf createEntry(long ledgerId, long entryId) {
        ByteBuf entry = Unpooled.buffer(64);
        entry.writeLong(ledgerId);
        entry.writeLong(entryId);
        entry.writeLong(entryId - 1);
        entry.writeBytes(("entry-" + entryId).getBytes(UTF_8));
        return entry;
    }

    private static ByteBuf createExplicitLac(long ledgerId, long lac) {
        ByteBuf entry = Unpooled.buffer(DigestManager.LAC_METADATA_LENGTH, DigestManager.LAC_METADATA_LENGTH);
        entry.writeLong(ledgerId);
        entry.writeLong(lac);
        return entry;
    }
}
