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

package org.apache.bookkeeper.statelib.impl.kv;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.File;
import org.apache.bookkeeper.common.coder.StringUtf8Coder;
import org.apache.bookkeeper.common.kv.KV;
import org.apache.bookkeeper.statelib.api.StateStoreSpec;
import org.apache.bookkeeper.statelib.api.exceptions.InvalidStateStoreException;
import org.apache.bookkeeper.statelib.api.exceptions.StateStoreException;
import org.apache.bookkeeper.statelib.api.exceptions.StateStoreRuntimeException;
import org.apache.bookkeeper.statelib.api.kv.KVIterator;
import org.apache.bookkeeper.statelib.api.kv.KVMulti;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.rocksdb.ColumnFamilyHandle;

/**
 * Unit test of {@link RocksdbKVStore}.
 */
public class TestRocksdbKVStore {

    private File tempDir;
    private StateStoreSpec spec;
    private RocksdbKVStore<String, String> store;

    @BeforeEach
    public void setUp(TestInfo testInfo) throws Exception {
        String methodName = testInfo.getTestMethod().get().getName();
        tempDir = java.nio.file.Files.createTempDirectory("test").toFile();
        spec = newSpec(methodName, 0);
        store = new RocksdbKVStore<>();
    }

    private StateStoreSpec newSpec(String methodName, int ttlSeconds) {
        return StateStoreSpec.builder()
            .name(methodName)
            .keyCoder(StringUtf8Coder.of())
            .valCoder(StringUtf8Coder.of())
            .localStateStoreDir(tempDir)
            .stream(methodName)
            .ttlSeconds(ttlSeconds)
            .build();
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (null != store) {
            store.close();
        }
        if (null != tempDir) {
            FileUtils.deleteDirectory(tempDir);
        }
    }

    //
    // Invalid Arguments Test Cases
    //

    @Test
    public void testNullPut() throws Exception {
        store.init(spec);
        assertThrows(NullPointerException.class, () -> store.put(null, "val"));
    }

    @Test
    public void testNullPutIfAbsent() throws Exception {
        store.init(spec);
        assertThrows(NullPointerException.class, () -> store.putIfAbsent(null, "val"));
    }

    @Test
    public void testNullGet() throws Exception {
        store.init(spec);
        assertThrows(NullPointerException.class, () -> store.get(null));
    }

    @Test
    public void testNullDelete() throws Exception {
        store.init(spec);
        assertThrows(NullPointerException.class, () -> store.delete(null));
    }

    @Test
    public void testMultiNullPut() throws Exception {
        store.init(spec);
        KVMulti<String, String> multi = store.multi();
        assertThrows(NullPointerException.class, () -> multi.put(null, "val"));
    }

    @Test
    public void testMultiNullDelete() throws Exception {
        store.init(spec);
        KVMulti<String, String> multi = store.multi();
        assertThrows(NullPointerException.class, () -> multi.delete(null));
    }

    @Test
    public void testMultiNullDeleteRangeFrom() throws Exception {
        store.init(spec);
        KVMulti<String, String> multi = store.multi();
        assertThrows(NullPointerException.class, () -> multi.deleteRange(null, "to"));
    }

    @Test
    public void testMultiNullDeleteRangeTo() throws Exception {
        store.init(spec);
        KVMulti<String, String> multi = store.multi();
        assertThrows(NullPointerException.class, () -> multi.deleteRange("from", null));
    }

    @Test
    public void testMultiNullDeleteRangeBoth() throws Exception {
        store.init(spec);
        KVMulti<String, String> multi = store.multi();
        assertThrows(NullPointerException.class, () -> multi.deleteRange(null, null));
    }

    //
    // Invalid State Test Cases
    //

    @Test
    public void testPutBeforeInit() {
        assertThrows(InvalidStateStoreException.class, () -> store.put("key", "val"));
    }

    @Test
    public void testPutIfAbsentBeforeInit() {
        assertThrows(InvalidStateStoreException.class, () -> store.putIfAbsent("key", "val"));
    }

    @Test
    public void testGetBeforeInit() {
        assertThrows(InvalidStateStoreException.class, () -> store.get("key"));
    }

    @Test
    public void testDeleteBeforeInit() {
        assertThrows(InvalidStateStoreException.class, () -> store.delete("key"));
    }

    @Test
    public void testRangeBeforeInit() {
        assertThrows(InvalidStateStoreException.class, () -> store.range("key1", "key2"));
    }

    @Test
    public void testMultiBeforeInit() {
        assertThrows(InvalidStateStoreException.class, () -> store.multi());
    }

    private void initThenClose() throws Exception {
        store.init(spec);
        store.close();
    }

    @Test
    public void testPutAfterClose() throws Exception {
        initThenClose();
        assertThrows(InvalidStateStoreException.class, () -> store.put("key", "val"));
    }

    @Test
    public void testPutIfAbsentAfterClose() throws Exception {
        initThenClose();
        assertThrows(InvalidStateStoreException.class, () -> store.putIfAbsent("key", "val"));
    }

    @Test
    public void testGetAfterClose() throws Exception {
        initThenClose();
        assertThrows(InvalidStateStoreException.class, () -> store.get("key"));
    }

    @Test
    public void testDeleteAfterClose() throws Exception {
        initThenClose();
        assertThrows(InvalidStateStoreException.class, () -> store.delete("key"));
    }

    @Test
    public void testRangeAfterClose() throws Exception {
        initThenClose();
        assertThrows(InvalidStateStoreException.class, () -> store.range("key1", "key2"));
    }

    @Test
    public void testMultiAfterClose() throws Exception {
        initThenClose();
        assertThrows(InvalidStateStoreException.class, () -> store.multi());
    }

    @Test
    public void testMultiExecutionAfterClose() throws Exception {
        store.init(spec);
        KVMulti<String, String> multi = store.multi();
        multi.put("key", "value");
        multi.delete("key");
        store.close();
        assertThrows(InvalidStateStoreException.class, multi::execute);
    }

    @Test
    public void testPutAfterMultiExecuted() throws Exception {
        store.init(spec);
        KVMulti<String, String> multi = store.multi();
        multi.execute();
        try {
            multi.put("key", "value");
            fail("Should fail put if a multi op is already executed");
        } catch (StateStoreRuntimeException sse) {
        }
    }

    @Test
    public void testDeleteRangeAfterMultiExecuted() throws Exception {
        store.init(spec);
        KVMulti<String, String> multi = store.multi();
        multi.execute();
        try {
            multi.deleteRange("from", "to");
            fail("Should fail put if a multi op is already executed");
        } catch (StateStoreRuntimeException sse) {
        }
    }

    @Test
    public void testDeleteAfterMultiExecuted() throws Exception {
        store.init(spec);
        KVMulti<String, String> multi = store.multi();
        multi.execute();
        try {
            multi.delete("key");
            fail("Should fail put if a multi op is already executed");
        } catch (StateStoreRuntimeException sse) {
        }
    }

    //
    // Operations
    //

    @Test
    public void testGetNull() throws Exception {
        store.init(spec);
        assertNull(store.get("key"));
    }

    @Test
    public void testGetValue() throws Exception {
        store.init(spec);
        store.put("key", "value");
        assertEquals("value", store.get("key"));
    }

    @ParameterizedTest
    @CsvSource({"0, default", "3600, default_ttl"})
    public void testReopenPreservesValueAndRevision(int ttlSeconds, String dataColumnFamily) throws Exception {
        StateStoreSpec reopenSpec = newSpec(spec.getName(), ttlSeconds);
        store.init(reopenSpec);
        ColumnFamilyHandle metaHandle = store.metaCfHandle;
        ColumnFamilyHandle dataHandle = store.dataCfHandle;
        ColumnFamilyHandle defaultHandle = store.getDb().getDefaultColumnFamily();
        assertEquals(".meta", new String(metaHandle.getName(), UTF_8));
        assertEquals(dataColumnFamily, new String(dataHandle.getName(), UTF_8));
        store.put("key", "value", 42L);
        store.close();
        assertFalse(metaHandle.isOwningHandle());
        assertFalse(dataHandle.isOwningHandle());
        assertFalse(defaultHandle.isOwningHandle());

        store = new RocksdbKVStore<>();
        store.init(reopenSpec);
        assertEquals("value", store.get("key"));
        assertEquals(42L, store.getLastRevision());
    }

    @ParameterizedTest
    @CsvSource({"0, 3600", "3600, 0"})
    public void testRejectReopenWithDifferentTtlMode(int originalTtl, int newTtl) throws Exception {
        store.init(newSpec(spec.getName(), originalTtl));
        store.close();

        store = new RocksdbKVStore<>();
        assertThrows(StateStoreException.class, () -> store.init(newSpec(spec.getName(), newTtl)));
    }

    private void writeKVs(int numPairs) {
        KVMulti<String, String> multi = store.multi();
        for (int i = 0; i < numPairs; i++) {
            multi.put("key-" + i, "value-" + i);
        }
        multi.execute();
    }

    @Test
    public void testAllRange() throws Exception {
        store.init(spec);
        writeKVs(10);
        KVIterator<String, String> iter = store.range(null, null);
        int idx = 0;
        while (iter.hasNext()) {
            KV<String, String> kv = iter.next();
            assertEquals("key-" + idx, kv.key());
            assertEquals("value-" + idx, kv.value());
            ++idx;
        }
        assertEquals(10, idx);
        iter.close();
    }

    @Test
    public void testHeadRange() throws Exception {
        store.init(spec);
        writeKVs(10);
        KVIterator<String, String> iter = store.range(null, "key-" + 5);
        int idx = 0;
        while (iter.hasNext()) {
            KV<String, String> kv = iter.next();
            assertEquals("key-" + idx, kv.key());
            assertEquals("value-" + idx, kv.value());
            ++idx;
        }
        assertEquals(6, idx);
        iter.close();
    }

    @Test
    public void testTailRange() throws Exception {
        store.init(spec);
        writeKVs(10);
        KVIterator<String, String> iter = store.range("key-" + 5, null);
        int idx = 5;
        while (iter.hasNext()) {
            KV<String, String> kv = iter.next();
            assertEquals("key-" + idx, kv.key());
            assertEquals("value-" + idx, kv.value());
            ++idx;
        }
        assertEquals(10, idx);
        iter.close();
    }

    @Test
    public void testSubRange() throws Exception {
        store.init(spec);
        writeKVs(10);
        KVIterator<String, String> iter = store.range("key-" + 5, "key-" + 7);
        int idx = 5;
        while (iter.hasNext()) {
            KV<String, String> kv = iter.next();
            assertEquals("key-" + idx, kv.key());
            assertEquals("value-" + idx, kv.value());
            ++idx;
        }
        assertEquals(8, idx);
        iter.close();
    }

    @Test
    public void testPutIfAbsent() throws Exception {
        store.init(spec);
        assertNull(store.putIfAbsent("key", "value"));
        assertEquals("value", store.get("key"));
        assertEquals("value", store.putIfAbsent("key", "another-value"));
        assertEquals("value", store.putIfAbsent("key", null));
    }

    @Test
    public void testDelete() throws Exception {
        store.init(spec);
        store.put("key", "value");
        assertEquals("value", store.get("key"));
        assertEquals("value", store.delete("key"));
        assertNull(store.get("key"));
    }

    @Test
    public void testPutNull() throws Exception {
        store.init(spec);
        store.put("key", "value");
        assertEquals("value", store.get("key"));
        store.put("key", null);
        assertNull(store.get("key"));
    }

}
