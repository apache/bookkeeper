/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.bookkeeper.bookie.storage.ldb;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.rocksdb.AbstractEventListener.EnabledEventCallback.ON_COMPACTION_BEGIN;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.AbstractEventListener;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.ChecksumType;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompactRangeOptions;
import org.rocksdb.CompactionJobInfo;
import org.rocksdb.CompressionType;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.SstFileReader;
import org.rocksdb.Status;

public class KeyValueStorageRocksDBTest {

    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void testCompatibleSstFormatWithAndWithoutConfigurationFiles() throws Exception {
        for (boolean useConfigurationFile : new boolean[]{false, true}) {
            for (KeyValueStorageFactory.DbConfigType type : KeyValueStorageFactory.DbConfigType.values()) {
                File directory = temporaryFolder.newFolder();
                ServerConfiguration configuration = new ServerConfiguration();
                // Explicit nonexistent paths ensure that the fallback does not load local operator settings.
                String defaultConf = new File(directory, "default.conf").toString();
                String ledgerConf = new File(directory, "ledger.conf").toString();
                String entryConf = new File(directory, "entry.conf").toString();
                if (useConfigurationFile) {
                    defaultConf = getClass().getClassLoader().getResource("conf/default_rocksdb.conf").getPath();
                    ledgerConf = getClass().getClassLoader().getResource("conf/ledger_metadata_rocksdb.conf").getPath();
                    entryConf = getClass().getClassLoader().getResource("conf/entry_location_rocksdb.conf").getPath();
                }
                configuration.setDefaultRocksDBConf(defaultConf);
                configuration.setLedgerMetadataRocksdbConf(ledgerConf);
                configuration.setEntryLocationRocksdbConf(entryConf);
                byte[] key = new byte[]{1};
                byte[] value = new byte[]{2};
                try (KeyValueStorageRocksDB storage = new KeyValueStorageRocksDB(
                        directory.toString(), "db", type, configuration)) {
                    storage.put(key, value);
                    storage.sync();
                    storage.compact();
                    assertArrayEquals(value, storage.get(key));
                    List<Path> ssts;
                    try (Stream<Path> files = Files.list(directory.toPath().resolve("db"))) {
                        ssts = files.filter(path -> path.toString().endsWith(".sst")).collect(Collectors.toList());
                    }
                    assertTrue("Compaction must produce an SST", !ssts.isEmpty());
                    for (Path sst : ssts) {
                        byte[] bytes = Files.readAllBytes(sst);
                        // The footer stores a little-endian format version before the 8-byte magic number.
                        // TableProperties.getFormatVersion() is not the block-based table footer version.
                        int format = ByteBuffer.wrap(bytes, bytes.length - 12, 4)
                                .order(ByteOrder.LITTLE_ENDIAN).getInt();
                        assertEquals("SST must be readable by RocksDB 7.9.2: " + sst, 5, format);
                    }
                }
            }
        }
    }

    @Test
    public void testEntryLocationPartitionedIndexAndFilters() throws Exception {
        File directory = temporaryFolder.newFolder();
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.setEntryLocationRocksdbConf(new File(directory, "entry.conf").toString());
        // Small data blocks give the SST enough index entries to span several 4 KiB index partitions.
        configuration.setProperty("dbStorage_rocksDB_blockSize", 256);
        assertTrue(writeAndCheckEntryLocationSst(configuration, true) > 1);

        configuration.setProperty("dbStorage_rocksDB_partitionedIndexAndFiltersEnabled", false);
        assertEquals(0, writeAndCheckEntryLocationSst(configuration, false));

        configuration = new ServerConfiguration();
        configuration.setEntryLocationRocksdbConf(
                getClass().getClassLoader().getResource("conf/entry_location_rocksdb.conf").getPath());
        assertTrue(writeAndCheckEntryLocationSst(configuration, true) > 0);
    }

    /**
     * Writes 10 ledgers of 1000 entries, compacts them into SSTs and checks their index and filter layout and
     * lookups. Returns the number of index partitions.
     */
    private long writeAndCheckEntryLocationSst(ServerConfiguration configuration, boolean partitioned)
            throws Exception {
        final int ledgers = 10;
        final int entries = 1000;
        File directory = temporaryFolder.newFolder();
        try (KeyValueStorageRocksDB storage = new KeyValueStorageRocksDB(
                directory.toString(), "db", KeyValueStorageFactory.DbConfigType.EntryLocation, configuration)) {
            for (int ledgerId = 0; ledgerId < ledgers; ledgerId++) {
                for (int entryId = 0; entryId < entries; entryId++) {
                    storage.put(entryLocationKey(ledgerId, entryId), location(ledgerId, entryId));
                }
            }
            storage.compact();
            List<Path> ssts;
            try (Stream<Path> files = Files.list(directory.toPath().resolve("db"))) {
                ssts = files.filter(path -> path.toString().endsWith(".sst")).collect(Collectors.toList());
            }
            assertTrue("Compaction must produce an SST", !ssts.isEmpty());
            long indexPartitions = 0;
            for (Path sst : ssts) {
                try (Options options = new Options(); SstFileReader reader = new SstFileReader(options)) {
                    reader.open(sst.toString());
                    indexPartitions += reader.getTableProperties().getIndexPartitions();
                    // 10 bits per key: the filter needs several 4 KiB partitions when it is partitioned.
                    assertTrue(reader.getTableProperties().getFilterSize() > 2 * 4096);
                }
                // The metaindex block is not compressed and names the filter block by its kind.
                String content = new String(Files.readAllBytes(sst), StandardCharsets.ISO_8859_1);
                assertEquals(partitioned, content.contains("partitionedfilter."));
                assertEquals(!partitioned, content.contains("fullfilter."));
            }

            for (int ledgerId = 0; ledgerId < ledgers; ledgerId++) {
                for (int entryId = 0; entryId < entries; entryId++) {
                    assertArrayEquals(location(ledgerId, entryId), storage.get(entryLocationKey(ledgerId, entryId)));
                }
                assertNull(storage.get(entryLocationKey(ledgerId, entries)));
                assertNull(storage.get(entryLocationKey(ledgerId + ledgers, 0)));
                assertArrayEquals(entryLocationKey(ledgerId, entries - 1),
                        storage.getFloor(entryLocationKey(ledgerId, Long.MAX_VALUE)).getKey());
            }
            return indexPartitions;
        }
    }

    private static byte[] entryLocationKey(long ledgerId, long entryId) {
        return ByteBuffer.allocate(16).putLong(ledgerId).putLong(entryId).array();
    }

    private static byte[] location(long ledgerId, long entryId) {
        return ByteBuffer.allocate(8).putLong(ledgerId << 32 | entryId * 1024).array();
    }

    @Test
    public void testCancelInProgressNativeCompaction() throws Exception {
        RocksDB.loadLibrary();
        File directory = temporaryFolder.newFolder();
        AtomicBoolean cancelFirstCompaction = new AtomicBoolean(true);
        byte[] key = {1};
        byte[] value = {2};
        try (CompactRangeOptions compactRangeOptions = new CompactRangeOptions().setCanceled(false);
                AbstractEventListener listener = new AbstractEventListener(ON_COMPACTION_BEGIN) {
                    @Override
                    public void onCompactionBegin(RocksDB rocksDB, CompactionJobInfo compactionJobInfo) {
                        if (cancelFirstCompaction.getAndSet(false)) {
                            compactRangeOptions.setCanceled(true);
                        }
                    }
                };
                Options options = new Options().setCreateIfMissing(true).setDisableAutoCompactions(true)
                        .setNumLevels(2)
                        // Different compression on the destination level forces a rewrite instead of a trivial move.
                        .setCompressionPerLevel(List.of(CompressionType.NO_COMPRESSION,
                                CompressionType.SNAPPY_COMPRESSION))
                        .setListeners(List.of(listener));
                RocksDB rocksDB = RocksDB.open(options, directory.toString());
                FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            rocksDB.put(key, new byte[] {1});
            rocksDB.flush(flushOptions);
            rocksDB.put(key, value);
            rocksDB.flush(flushOptions);

            RocksDBException exception = assertThrows(RocksDBException.class,
                    () -> rocksDB.compactRange(rocksDB.getDefaultColumnFamily(), null, null, compactRangeOptions));
            assertNotNull(exception.getStatus());
            assertEquals(Status.Code.Incomplete, exception.getStatus().getCode());
            assertTrue(KeyValueStorageRocksDB.isCompactionCancellationStatus(exception));

            rocksDB.compactRange();
            assertArrayEquals(value, rocksDB.get(key));
        }
    }

    @Test
    public void testCancelCompactionDuringStartupAndCompactAgain() throws Exception {
        File directory = temporaryFolder.newFolder();
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.setEntryLocationRocksdbConf(new File(directory, "entry.conf").toString());
        CountDownLatch readingMetadata = new CountDownLatch(1);
        CountDownLatch cancellationRequested = new CountDownLatch(1);
        byte[] key = entryLocationKey(1, 1);
        byte[] value = location(1, 1);

        try (KeyValueStorageRocksDB storage = new KeyValueStorageRocksDB(
                directory.toString(), "db", KeyValueStorageFactory.DbConfigType.EntryLocation, configuration) {
            @Override
            long getRocksDBSize() {
                // Gate the metadata read so cancellation reaches the real JNI call without a timing race.
                readingMetadata.countDown();
                assertTrue(awaitUninterruptibly(cancellationRequested, 10, TimeUnit.SECONDS));
                return super.getRocksDBSize();
            }
        }) {
            storage.put(key, value);
            storage.sync();
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<Boolean> cancelled = executor.submit(() -> {
                    try {
                        assertTrue(readingMetadata.await(10, TimeUnit.SECONDS));
                        assertTrue(storage.isCompacting());
                        return storage.cancelCompaction();
                    } finally {
                        cancellationRequested.countDown();
                    }
                });
                assertThrows(EntryLocationIndexCompactionCancelledException.class, storage::compact);
                assertTrue(cancelled.get(10, TimeUnit.SECONDS));
                assertFalse(storage.isCompacting());
                assertFalse(storage.cancelCompaction());

                storage.compact();
                assertArrayEquals(value, storage.get(key));
                assertFalse(storage.isCompacting());
                assertFalse(storage.cancelCompaction());
            } finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    public void testCancelCompactionWhenNoCompactionIsRunning() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        File tmpDir = Files.createTempDirectory("bk-kv-rocksdbtest-cancel").toFile();
        Files.createDirectory(Paths.get(tmpDir.toString(), "subDir"));
        KeyValueStorageRocksDB rocksDB = new KeyValueStorageRocksDB(tmpDir.toString(), "subDir",
                KeyValueStorageFactory.DbConfigType.EntryLocation, configuration);
        try {
            assertFalse(rocksDB.cancelCompaction());
        } finally {
            rocksDB.close();
        }
    }

    @Test
    public void testRocksDBInitiateWithBookieConfiguration() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.setEntryLocationRocksdbConf("entry_location_rocksdb.conf");
        File tmpDir = Files.createTempDirectory("bk-kv-rocksdbtest-conf").toFile();
        Files.createDirectory(Paths.get(tmpDir.toString(), "subDir"));
        KeyValueStorageRocksDB rocksDB = new KeyValueStorageRocksDB(tmpDir.toString(), "subDir",
            KeyValueStorageFactory.DbConfigType.EntryLocation, configuration);
        assertNull(rocksDB.getColumnFamilyDescriptors());

        Options options = (Options) rocksDB.getOptions();
        assertEquals(64 * 1024 * 1024, options.writeBufferSize());
        assertEquals(4, options.maxWriteBufferNumber());
        assertEquals(256 * 1024 * 1024, options.maxBytesForLevelBase());
        assertEquals(true, options.levelCompactionDynamicLevelBytes());
        rocksDB.close();
    }

    @Test
    public void testRocksDBInitiateWithConfigurationFile() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        URL url = getClass().getClassLoader().getResource("test_entry_location_rocksdb.conf");
        configuration.setEntryLocationRocksdbConf(url.getPath());
        File tmpDir = Files.createTempDirectory("bk-kv-rocksdbtest-file").toFile();
        Files.createDirectory(Paths.get(tmpDir.toString(), "subDir"));
        KeyValueStorageRocksDB rocksDB = new KeyValueStorageRocksDB(tmpDir.toString(), "subDir",
            KeyValueStorageFactory.DbConfigType.EntryLocation, configuration);
        assertNotNull(rocksDB.getColumnFamilyDescriptors());

        DBOptions dbOptions = (DBOptions) rocksDB.getOptions();
        assertTrue(dbOptions.createIfMissing());
        assertEquals(1, dbOptions.keepLogFileNum());
        assertEquals(1000, dbOptions.maxTotalWalSize());

        List<ColumnFamilyDescriptor> columnFamilyDescriptorList = rocksDB.getColumnFamilyDescriptors();
        ColumnFamilyOptions familyOptions = columnFamilyDescriptorList.get(0).getOptions();
        assertEquals(CompressionType.LZ4_COMPRESSION, familyOptions.compressionType());
        assertEquals(1024, familyOptions.writeBufferSize());
        assertEquals(1, familyOptions.maxWriteBufferNumber());
        assertEquals(true, familyOptions.levelCompactionDynamicLevelBytes());
        rocksDB.close();
    }

    @Test
    public void testReadChecksumTypeFromBookieConfiguration() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.setEntryLocationRocksdbConf("entry_location_rocksdb.conf");
        File tmpDir = Files.createTempDirectory("bk-kv-rocksdbtest-conf").toFile();
        Files.createDirectory(Paths.get(tmpDir.toString(), "subDir"));
        KeyValueStorageRocksDB rocksDB = new KeyValueStorageRocksDB(tmpDir.toString(), "subDir",
            KeyValueStorageFactory.DbConfigType.EntryLocation, configuration);
        assertNull(rocksDB.getColumnFamilyDescriptors());

        Options options = (Options) rocksDB.getOptions();
        assertEquals(ChecksumType.kxxHash, ((BlockBasedTableConfig) options.tableFormatConfig()).checksumType());
    }

    //@Test
    public void testReadChecksumTypeFromConfigurationFile() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        URL url = getClass().getClassLoader().getResource("test_entry_location_rocksdb.conf");
        configuration.setEntryLocationRocksdbConf(url.getPath());
        File tmpDir = Files.createTempDirectory("bk-kv-rocksdbtest-file").toFile();
        Files.createDirectory(Paths.get(tmpDir.toString(), "subDir"));
        KeyValueStorageRocksDB rocksDB = new KeyValueStorageRocksDB(tmpDir.toString(), "subDir",
            KeyValueStorageFactory.DbConfigType.EntryLocation, configuration);
        assertNotNull(rocksDB.getColumnFamilyDescriptors());

        List<ColumnFamilyDescriptor> columnFamilyDescriptorList = rocksDB.getColumnFamilyDescriptors();
        ColumnFamilyOptions familyOptions = columnFamilyDescriptorList.get(0).getOptions();
        // There is a bug in RocksDB, which can't load BlockedBasedTableConfig from Options file.
        // https://github.com/facebook/rocksdb/issues/5297
        // After the PR: https://github.com/facebook/rocksdb/pull/10826 merge, we can turn on this test.
        assertEquals(ChecksumType.kxxHash, ((BlockBasedTableConfig) familyOptions.tableFormatConfig()).checksumType());
    }

    @Test
    public void testLevelCompactionDynamicLevelBytesFromConfigurationFile() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        URL url = getClass().getClassLoader().getResource("conf/entry_location_rocksdb.conf");
        configuration.setEntryLocationRocksdbConf(url.getPath());
        File tmpDir = Files.createTempDirectory("bk-kv-rocksdbtest-file").toFile();
        Files.createDirectory(Paths.get(tmpDir.toString(), "subDir"));
        KeyValueStorageRocksDB rocksDB = new KeyValueStorageRocksDB(tmpDir.toString(), "subDir",
                KeyValueStorageFactory.DbConfigType.EntryLocation, configuration);
        assertNotNull(rocksDB.getColumnFamilyDescriptors());

        List<ColumnFamilyDescriptor> columnFamilyDescriptorList = rocksDB.getColumnFamilyDescriptors();
        ColumnFamilyOptions familyOptions = columnFamilyDescriptorList.get(0).getOptions();
        assertEquals(true, familyOptions.levelCompactionDynamicLevelBytes());
    }

    @Test
    public void testCallCountAfterClose() throws IOException {
        ServerConfiguration configuration = new ServerConfiguration();
        URL url = getClass().getClassLoader().getResource("test_entry_location_rocksdb.conf");
        configuration.setEntryLocationRocksdbConf(url.getPath());
        File tmpDir = Files.createTempDirectory("bk-kv-rocksdbtest-file").toFile();
        Files.createDirectory(Paths.get(tmpDir.toString(), "subDir"));
        KeyValueStorageRocksDB rocksDB = new KeyValueStorageRocksDB(tmpDir.toString(), "subDir",
                KeyValueStorageFactory.DbConfigType.EntryLocation, configuration);
        assertNotNull(rocksDB.getColumnFamilyDescriptors());
        rocksDB.close();
        IOException exception = assertThrows(IOException.class, rocksDB::count);
        assertEquals("RocksDB is closed", exception.getMessage());
    }
}
