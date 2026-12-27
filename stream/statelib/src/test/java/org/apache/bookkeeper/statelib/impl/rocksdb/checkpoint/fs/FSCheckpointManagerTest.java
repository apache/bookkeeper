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
package org.apache.bookkeeper.statelib.impl.rocksdb.checkpoint.fs;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.collect.Lists;
import java.io.File;
import java.io.OutputStream;
import java.nio.file.NoSuchFileException;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit test of {@link FSCheckpointManager}.
 */
public class FSCheckpointManagerTest {

    private static final byte[] TEST_BYTES = "fs-checkpoint-manager".getBytes(UTF_8);

    @TempDir
    File testFolder;

    private String methodName;
    private File rootDir;
    private FSCheckpointManager cm;

    @BeforeEach
    public void setUp(TestInfo testInfo) throws Exception {
        this.methodName = testInfo.getTestMethod().get().getName();
        this.rootDir = new File(testFolder, "checkpoints");
        assertTrue(this.rootDir.mkdir());
        this.cm = new FSCheckpointManager(rootDir);
    }

    @Test
    public void testListFilesEmpty() throws Exception {
        new File(rootDir, methodName).mkdir();
        assertTrue(cm.listFiles(methodName).isEmpty());
    }

    @Test
    public void testListFilesNotFound() throws Exception {
        assertTrue(cm.listFiles(methodName).isEmpty());
    }

    @Test
    public void testListFiles() throws Exception {
        int numFiles = 3;
        List<String> expectedFiles = Lists.newArrayListWithExpectedSize(3);

        File testDir = new File(rootDir, methodName);
        testDir.mkdir();
        for (int i = 0; i < numFiles; ++i) {
            String filename = methodName + "-" + i;
            expectedFiles.add(filename);
            new File(testDir, filename).mkdir();
        }
        List<String> files = cm.listFiles(methodName);
        Collections.sort(files);

        assertEquals(expectedFiles, files);
    }

    @Test
    public void testFileExists() throws Exception {
        File testDir = new File(new File(rootDir, methodName), "test");
        testDir.mkdirs();
        assertTrue(cm.fileExists(methodName + "/test"));
        assertFalse(cm.fileExists(methodName + "/test2"));
    }

    @Test
    public void testFileRename() throws Exception {
        File srcDir = new File(rootDir, "src");
        srcDir.mkdir();
        File destDir = new File(rootDir, "dest");
        destDir.mkdir();

        String srcFilePath = "src/" + methodName;
        String destFilePath = "dest/" + methodName;
        OutputStream os = cm.openOutputStream(srcFilePath);
        os.write(TEST_BYTES);
        os.flush();
        os.close();

        cm.rename(srcFilePath, destFilePath);
        assertTrue(cm.fileExists(destFilePath));
        assertFalse(cm.fileExists(srcFilePath));
    }

    @Test
    public void testFileRenameDirNotExists() throws Exception {
        File srcDir = new File(rootDir, "src");
        srcDir.mkdir();

        String srcFilePath = "src/" + methodName;
        String destFilePath = "dest/" + methodName;
        OutputStream os = cm.openOutputStream(srcFilePath);
        os.write(TEST_BYTES);
        os.flush();
        os.close();

        try {
            cm.rename(srcFilePath, destFilePath);
            fail("Should fail to rename if the dest dir doesn't exist");
        } catch (NoSuchFileException e) {
            // expected
        }
        assertFalse(cm.fileExists(destFilePath));
        assertTrue(cm.fileExists(srcFilePath));
    }

}
