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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.apache.bookkeeper.statelib.api.checkpoint.CheckpointStore;
import org.apache.bookkeeper.statelib.impl.rocksdb.checkpoint.CheckpointFile;
import org.apache.bookkeeper.stream.proto.kv.store.CheckpointMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/** Regression coverage for checkpoint restore (BOOKKEEPER #5113). */
class CheckpointFileTest {

    @ParameterizedTest(name = "copyFromRemote with readFailure={0}")
    @ValueSource(booleans = {false, true})
    void testCopyFromRemote(boolean readFailure, @TempDir Path dir) throws Exception {
        CheckpointMetadata metadata = new CheckpointMetadata();
        metadata.addFile("CURRENT");
        CheckpointFile file = CheckpointFile.list(dir.toFile(), metadata).get(0);
        CheckpointStore store = mock(CheckpointStore.class);
        byte[] data = {1, 2, 3};
        Path source = Files.write(dir.resolve("source"), data);
        try (FileInputStream input = spy(new FileInputStream(source.toFile()))) {
            when(store.openInputStream(anyString())).thenReturn(input);
            if (readFailure) {
                IOException failure = new IOException("Injected read failure");
                doThrow(failure).when(input).read(any(byte[].class), anyInt(), anyInt());
                // Run the real copy inline so it fails before the first isDone() check.
                try (MockedStatic<CompletableFuture> futures =
                         Mockito.mockStatic(CompletableFuture.class, Mockito.CALLS_REAL_METHODS)) {
                    futures.when(() -> CompletableFuture.supplyAsync(any())).thenAnswer(call -> {
                        Supplier<Long> task = call.getArgument(0);
                        CompletableFuture<Long> copy = CompletableFuture.supplyAsync(task, Runnable::run);
                        assertSame(failure, assertThrows(CompletionException.class, copy::join).getCause());
                        return copy;
                    });
                    assertAll(
                        () -> assertThrows(IOException.class,
                            () -> file.copyFromRemote(store, "db", "cp", Duration.ofSeconds(5)),
                            "copyFromRemote swallowed the read failure"),
                        () -> assertFalse(input.getFD().valid(), "Failed copy left the input open"));
                }
            } else {
                file.copyFromRemote(store, "db", "cp", Duration.ofSeconds(5));
                assertArrayEquals(data, Files.readAllBytes(file.getFile().toPath()));
                assertFalse(input.getFD().valid(), "Successful copy left the input open");
            }
        }
    }


    @Test
    void testCopyFromRemoteTimeout(@TempDir Path dir) throws Exception {
        CheckpointMetadata metadata = new CheckpointMetadata();
        metadata.addFile("CURRENT");

        CheckpointFile file = CheckpointFile.list(dir.toFile(), metadata).get(0);
        CheckpointStore store = mock(CheckpointStore.class);
        InputStream input = mock(InputStream.class);

        when(store.openInputStream(anyString())).thenReturn(input);

        Object lock = new Object();
        CountDownLatch readStarted = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);

        // Simulate a blocked read holding the lock.
        when(input.read(any(byte[].class), anyInt(), anyInt())).thenAnswer(invocation -> {
            synchronized (lock) {
                readStarted.countDown();
                releaseRead.await(15, TimeUnit.SECONDS);
                return -1;
            }
        });

        // Closing the stream requires the same lock.
        doAnswer(invocation -> {
            synchronized (lock) {
                closed.countDown();
                return null;
            }
        }).when(input).close();

        try {
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                assertThrows(TimeoutException.class,
                        () -> file.copyFromRemote(store, "db", "cp", Duration.ofSeconds(1)));
            });

            assertEquals(0L, readStarted.getCount());
        } finally {
            releaseRead.countDown();
        }

        assertTrue(closed.await(5, TimeUnit.SECONDS));
    }
}
