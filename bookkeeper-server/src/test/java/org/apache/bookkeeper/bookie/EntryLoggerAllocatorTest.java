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

package org.apache.bookkeeper.bookie;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link EntryLoggerAllocator}.
 */
public class EntryLoggerAllocatorTest {

    private static final int FAILED_ALLOCATIONS = 20;

    private File ledgerDir;
    private File targetDir;

    @BeforeEach
    public void setUp() throws Exception {
        ledgerDir = File.createTempFile("entryLoggerAllocatorLedger", "dir");
        assertTrue(ledgerDir.delete());
        assertTrue(ledgerDir.mkdirs());
        targetDir = File.createTempFile("entryLoggerAllocatorTarget", "dir");
        assertTrue(targetDir.delete());
        assertTrue(targetDir.mkdirs());
    }

    @AfterEach
    public void tearDown() {
        deleteRecursive(ledgerDir);
        deleteRecursive(targetDir);
    }

    /**
     * When writing the last-log-id file of a ledger directory fails, for example because
     * the ledger directory was removed, a new entry log allocation fails after it has
     * opened the new entry log file. The allocator must then close the entry log channel
     * instead of leaking the file descriptor of the new entry log file.
     */
    @Test
    public void testFailedAllocationClosesEntryLogChannel() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setEntryLogFilePreAllocationEnabled(false);
        LedgerDirsManager ledgerDirsManager = new LedgerDirsManager(conf, new File[] { ledgerDir },
                new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()));
        EntryLoggerAllocator allocator = new EntryLoggerAllocator(conf, ledgerDirsManager,
                new DefaultEntryLogger.RecentEntryLogsStatus(0), 0, UnpooledByteBufAllocator.DEFAULT);

        // Warm up the allocator with one successful allocation, so that class loading and
        // buffer allocation don't open file descriptors while counting them.
        DefaultEntryLogger.BufferedLogChannel warmupChannel = allocator.createNewLog(targetDir);
        warmupChannel.close();

        // Remove the ledger directory so that setLastLogId fails with a FileNotFoundException
        // after the entry log channel has been opened.
        deleteRecursive(ledgerDir);

        int fdsBefore = openFileDescriptorCount();
        for (int i = 0; i < FAILED_ALLOCATIONS; i++) {
            try {
                allocator.createNewLog(targetDir);
                fail("Expected an IOException because the ledger directory is gone");
            } catch (IOException e) {
                assertTrue(e instanceof FileNotFoundException
                                && e.getMessage() != null && e.getMessage().contains("lastId"),
                        "Unexpected failure while allocating a new entry log: " + e);
            }
        }
        int leakedFds = openFileDescriptorCount() - fdsBefore;
        assertTrue(leakedFds <= 1, "Failed entry log allocations leaked " + leakedFds + " file descriptors");
        allocator.stop();
    }

    /**
     * Counts the file descriptors currently open by this process, or aborts the test when
     * the platform does not expose them.
     */
    private static int openFileDescriptorCount() {
        File procSelfFd = new File("/proc/self/fd");
        File devFd = new File("/dev/fd");
        File fdDir = procSelfFd.isDirectory() ? procSelfFd : devFd;
        String[] descriptors = fdDir.list();
        Assumptions.assumeTrue(descriptors != null,
                "Cannot count open file descriptors on this platform");
        return descriptors.length;
    }

    private static void deleteRecursive(File file) {
        if (file.isDirectory()) {
            File[] children = file.listFiles();
            if (children != null) {
                for (File child : children) {
                    deleteRecursive(child);
                }
            }
        }
        file.delete();
    }
}
