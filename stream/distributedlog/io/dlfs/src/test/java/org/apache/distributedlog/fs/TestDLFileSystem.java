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

package org.apache.distributedlog.fs;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.InputStreamReader;
import java.lang.reflect.Field;
import java.util.Arrays;
import lombok.CustomLog;
import org.apache.distributedlog.DLSN;
import org.apache.distributedlog.api.DistributedLogManager;
import org.apache.distributedlog.api.LogReader;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.distributedlog.exceptions.LogEmptyException;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Integration test for {@link DLFileSystem}.
 */
@CustomLog
public class TestDLFileSystem extends TestDLFSBase {

    @TempDir
    public File tmpDir;

    @Test
    public void testOpenFileNotFound() {
        Path path = new Path("not-found-file");
        assertThrows(FileNotFoundException.class, () -> fs.open(path, 1024));
    }

    private DLFileSystem fileSystemWithNamespace(Namespace namespace) throws Exception {
        DLFileSystem fileSystem = new DLFileSystem();
        Field namespaceField = DLFileSystem.class.getDeclaredField("namespace");
        namespaceField.setAccessible(true);
        namespaceField.set(fileSystem, namespace);
        return fileSystem;
    }

    @Test
    public void testOpenEmptyLogClosesReaderAndManager() throws Exception {
        Namespace namespace = mock(Namespace.class);
        DistributedLogManager dlm = mock(DistributedLogManager.class);
        LogReader reader = mock(LogReader.class);
        when(namespace.openLog("empty-log")).thenReturn(dlm);
        when(dlm.openLogReader(DLSN.InitialDLSN)).thenReturn(reader);
        when(dlm.getLastTxId()).thenThrow(new LogEmptyException("empty log"));

        try {
            fileSystemWithNamespace(namespace).open(new Path("/empty-log"), 1024);
            fail("expected FileNotFoundException");
        } catch (FileNotFoundException expected) {
            verify(reader).close();
            verify(dlm).close();
        }
    }

    @Test
    public void testGetFileStatusEmptyLogClosesManager() throws Exception {
        Namespace namespace = mock(Namespace.class);
        DistributedLogManager dlm = mock(DistributedLogManager.class);
        when(namespace.logExists("empty-log")).thenReturn(true);
        when(namespace.openLog("empty-log")).thenReturn(dlm);
        when(dlm.getLastTxId()).thenThrow(new LogEmptyException("empty log"));

        FileStatus status = fileSystemWithNamespace(namespace).getFileStatus(new Path("/empty-log"));

        assertEquals(0L, status.getLen());
        verify(dlm).close();
    }

    @Test
    public void testBasicIO() throws Exception {
        Path path = new Path("/path/to/" + testName);

        assertFalse(fs.exists(path));

        try (FSDataOutputStream out = fs.create(path)) {
            for (int i = 0; i < 100; i++) {
                out.writeBytes("line-" + i + "\n");
            }
            out.flush();
        }
        assertTrue(fs.exists(path));

        File tempFile = File.createTempFile("tmp", "", tmpDir);
        Path localDst = new Path(tempFile.getPath());
        // copy the file
        fs.copyToLocalFile(path, localDst);
        // copy the file to dest
        fs.copyFromLocalFile(localDst, new Path(testName + "-copied"));

        // rename
        Path dstPath = new Path(testName + "-renamed");
        fs.rename(path, dstPath);
        assertFalse(fs.exists(path));
        assertTrue(fs.exists(dstPath));

        try (BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(dstPath, 1134)))) {
            int lineno = 0;
            String line;
            while ((line = reader.readLine()) != null) {
                assertEquals("line-" + lineno, line);
                ++lineno;
            }
            assertEquals(100, lineno);
        }


        // delete the file
        fs.delete(dstPath, false);
        assertFalse(fs.exists(dstPath));
    }

    @Test
    public void testWriteDoesNotKeepCallerBuffer() throws Exception {
        int numBlocks = 200;
        int blockSize = 100;
        byte[] expected = new byte[numBlocks * blockSize];

        // small writes go through the internal buffer of the BufferedOutputStream, which is reused
        Path smallWrites = new Path("/path/to/" + testName + "-small");
        try (FSDataOutputStream out = fs.create(smallWrites)) {
            for (int i = 0; i < numBlocks; i++) {
                byte[] block = new byte[blockSize];
                Arrays.fill(block, (byte) (i + 1));
                System.arraycopy(block, 0, expected, i * blockSize, blockSize);
                out.write(block);
            }
        }
        assertArrayEquals(expected, readFully(smallWrites, expected.length));

        // large writes bypass that buffer, so here the caller reuses its own array
        int largeSize = 128 * 1024;
        byte[] expectedLarge = new byte[3 * largeSize];
        Path largeWrites = new Path("/path/to/" + testName + "-large");
        try (FSDataOutputStream out = fs.create(largeWrites)) {
            byte[] block = new byte[largeSize];
            for (int i = 0; i < 3; i++) {
                Arrays.fill(block, (byte) (i + 1));
                System.arraycopy(block, 0, expectedLarge, i * largeSize, largeSize);
                out.write(block);
            }
        }
        assertArrayEquals(expectedLarge, readFully(largeWrites, expectedLarge.length));
    }

    private byte[] readFully(Path path, int length) throws Exception {
        assertEquals(length, fs.getFileStatus(path).getLen());
        byte[] data = new byte[length];
        try (FSDataInputStream in = fs.open(path, 1024)) {
            in.readFully(data);
        }
        return data;
    }

    @Test
    public void testListStatuses() throws Exception {
        Path parentPath = new Path("/path/to/" + testName);
        assertFalse(fs.exists(parentPath));
        try (FSDataOutputStream parentOut = fs.create(parentPath)) {
            parentOut.writeBytes("parent");
            parentOut.flush();
        }
        assertTrue(fs.exists(parentPath));

        int numLogs = 3;
        for (int i = 0; i < numLogs; i++) {
            Path path = new Path("/path/to/" + testName
                + "/" + testName + "-" + i);
            assertFalse(fs.exists(path));
            try (FSDataOutputStream out = fs.create(path)) {
                out.writeBytes("line");
                out.flush();
            }
            assertTrue(fs.exists(path));
        }
        FileStatus[] files = fs.listStatus(new Path("/path/to/" + testName));

        assertEquals(3, files.length);
        for (int i = 0; i < numLogs; i++) {
            FileStatus file = files[i];
            assertEquals(4, file.getLen());
            assertFalse(file.isDirectory());
            assertEquals(3, file.getReplication());
            assertEquals(0L, file.getModificationTime());
            assertEquals(
                new Path("/path/to/" + testName + "/" + testName + "-" + i),
                file.getPath());
        }
    }

    @Test
    public void testMkDirs() throws Exception {
        Path path = new Path("/path/to/" + testName);
        assertFalse(fs.exists(path));
        assertTrue(fs.mkdirs(path));
        assertTrue(fs.exists(path));
        assertTrue(fs.mkdirs(path));
    }

    @Test
    public void testTruncation() {
        Path path = new Path("/path/to/" + testName);
        assertThrows(UnsupportedOperationException.class, () -> fs.truncate(path, 10));
    }

    @Test
    public void testDeleteRecursive() throws Exception {
        int numLogs = 3;
        for (int i = 0; i < numLogs; i++) {
            Path path = new Path("/path/to/" + testName
                + "/" + testName + "-" + i);
            assertFalse(fs.exists(path));
            try (FSDataOutputStream out = fs.create(path)) {
                out.writeBytes("line");
                out.flush();
            }
            assertTrue(fs.exists(path));
        }

        fs.delete(new Path("/path/to/" + testName), true);
        FileStatus[] files = fs.listStatus(new Path("/path/to/" + testName));
        assertEquals(0, files.length);
    }

    @Test
    public void testCreateOverwrite() throws Exception {
        Path path = new Path("/path/to/" + testName);
        assertFalse(fs.exists(path));
        byte[] originData = "original".getBytes(UTF_8);
        try (FSDataOutputStream out = fs.create(path)) {
            out.write(originData);
            out.flush();
        }

        try (FSDataInputStream in = fs.open(path, 1024)) {
            assertEquals(originData.length, in.available());
            byte[] readData = new byte[originData.length];
            assertEquals(originData.length, in.read(readData));
            assertArrayEquals(originData, readData);
        }

        byte[] overwrittenData = "overwritten".getBytes(UTF_8);
        try (FSDataOutputStream out = fs.create(path, true)) {
            out.write(overwrittenData);
            out.flush();
        }

        try (FSDataInputStream in = fs.open(path, 1024)) {
            assertEquals(overwrittenData.length, in.available());
            byte[] readData = new byte[overwrittenData.length];
            assertEquals(overwrittenData.length, in.read(readData));
            assertArrayEquals(overwrittenData, readData);
        }
    }

    @Test
    public void testAppend() throws Exception {
        Path path = new Path("/path/to/" + testName);
        assertFalse(fs.exists(path));
        byte[] originData = "original".getBytes(UTF_8);
        try (FSDataOutputStream out = fs.create(path)) {
            out.write(originData);
            out.flush();
        }

        try (FSDataInputStream in = fs.open(path, 1024)) {
            assertEquals(originData.length, in.available());
            byte[] readData = new byte[originData.length];
            assertEquals(originData.length, in.read(readData));
            assertArrayEquals(originData, readData);
        }

        byte[] appendData = "append".getBytes(UTF_8);
        try (FSDataOutputStream out = fs.append(path, 1024)) {
            out.write(appendData);
            out.flush();
        }

        try (FSDataInputStream in = fs.open(path, 1024)) {
            assertEquals(originData.length + appendData.length, in.available());
            byte[] readData = new byte[originData.length];
            assertEquals(originData.length, in.read(readData));
            assertArrayEquals(originData, readData);
            readData = new byte[appendData.length];
            assertEquals(appendData.length, in.read(readData));
            assertArrayEquals(appendData, readData);
        }
    }

}
