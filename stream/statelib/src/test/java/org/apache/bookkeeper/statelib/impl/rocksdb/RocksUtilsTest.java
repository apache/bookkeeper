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
package org.apache.bookkeeper.statelib.impl.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.File;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.rocksdb.AbstractImmutableNativeReference;

/**
 * Unit test of {@link RocksUtils}.
 */
public class RocksUtilsTest {

    private String methodName;
    private String testPrefix;

    @BeforeEach
    public void setUp(TestInfo testInfo) {
        this.methodName = testInfo.getTestMethod().get().getName();
        this.testPrefix = "path/to/" + methodName;
    }

    @Test
    public void testCloseNull() {
        RocksUtils.close(null);
        assertTrue(true);
    }

    @Test
    public void testClose() {
        AbstractImmutableNativeReference ref = mock(AbstractImmutableNativeReference.class);
        RocksUtils.close(ref);
        verify(ref, times(1)).close();
    }

    @Test
    public void testIsSstFile() {
        assertTrue(RocksUtils.isSstFile(new File("test.sst")));
    }

    @Test
    public void testIsNotSstFile() {
        assertFalse(RocksUtils.isSstFile(new File("test.sst1")));
    }

    @Test
    public void testGetDestCheckpointsPath() {
        assertEquals(testPrefix + "/checkpoints", RocksUtils.getDestCheckpointsPath(testPrefix));
    }

    @Test
    public void testGetDestCheckpointPath() {
        assertEquals(
            testPrefix + "/checkpoints/" + methodName,
            RocksUtils.getDestCheckpointPath(testPrefix, methodName));
    }

    @Test
    public void testGetDestCheckpointMetadataPath() {
        assertEquals(
            testPrefix + "/checkpoints/" + methodName + "/metadata",
            RocksUtils.getDestCheckpointMetadataPath(testPrefix, methodName));
    }

    @Test
    public void testGetDestSstsPath() {
        assertEquals(
            testPrefix + "/ssts",
            RocksUtils.getDestSstsPath(testPrefix));
    }

    @Test
    public void testGetDestSStPathFile() {
        assertEquals(
            testPrefix + "/ssts/" + methodName,
            RocksUtils.getDestSstPath(testPrefix, new File("/path/to/" + methodName)));
    }

    @Test
    public void testGetDestSStPath() {
        assertEquals(
            testPrefix + "/ssts/" + methodName,
            RocksUtils.getDestSstPath(testPrefix, methodName));
    }

    @Test
    public void testGetDestTempSstPath() {
        assertEquals(
            testPrefix + "/checkpoints/" + methodName + "/" + methodName + ".sst",
            RocksUtils.getDestTempSstPath(
                testPrefix,
                methodName,
                new File("/path/to/" + methodName + ".sst")));
    }

    @Test
    public void testGetDestPath() {
        assertEquals(
            testPrefix + "/checkpoints/" + methodName + "/" + methodName + ".sst",
            RocksUtils.getDestTempSstPath(
                testPrefix,
                methodName,
                new File("/path/to/" + methodName + ".sst")));
    }

}
