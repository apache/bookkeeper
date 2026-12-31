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
package org.apache.bookkeeper.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.NavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Unit tests for {@link SnapshotMap}.
 */
public class SnapshotMapTest {

    @Test
    @Timeout(30)
    public void testBasicOperations() {
        SnapshotMap<Long, String> map = new SnapshotMap<>();
        assertTrue(map.snapshot().isEmpty());
        assertFalse(map.containsKey(1L));

        map.put(1L, "a");
        assertTrue(map.containsKey(1L));

        NavigableMap<Long, String> snap = map.snapshot();
        assertEquals("a", snap.get(1L));
        assertTrue(map.containsKey(1L));

        map.remove(1L);
        assertFalse(map.containsKey(1L));
        assertFalse(map.snapshot().containsKey(1L));
    }

    @Test
    @Timeout(30)
    public void testConcurrentSnapshotKeepsInFlightBatchVisible() throws Exception {
        SnapshotMap<Long, Boolean> map = new SnapshotMap<>();
        CountDownLatch firstMergeEntered = new CountDownLatch(1);
        CountDownLatch allowFirstMergeToProceed = new CountDownLatch(1);
        AtomicBoolean blockNextPut = new AtomicBoolean(true);
        map.snapshot = createBlockingFirstPutMap(blockNextPut, firstMergeEntered, allowFirstMergeToProceed);

        map.put(1L, true);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<NavigableMap<Long, Boolean>> firstFuture = executor.submit(map::snapshot);
            assertTrue(firstMergeEntered.await(5, TimeUnit.SECONDS));

            // Writes and lookups must stay unblocked while the first merge is in flight.
            map.put(2L, true);
            assertTrue(map.containsKey(1L));
            assertTrue(map.containsKey(2L));

            Future<NavigableMap<Long, Boolean>> secondFuture = executor.submit(map::snapshot);
            try {
                NavigableMap<Long, Boolean> secondResult = secondFuture.get(200, TimeUnit.MILLISECONDS);
                assertTrue(map.containsKey(1L), "in-flight key must remain visible to containsKey");
                assertTrue(secondResult.containsKey(1L), "returned snapshot must include earlier batch");
            } catch (TimeoutException expected) {
                assertTrue(map.containsKey(1L), "in-flight key must remain visible while second snapshot waits");
            } finally {
                allowFirstMergeToProceed.countDown();
            }

            NavigableMap<Long, Boolean> firstResult = firstFuture.get(5, TimeUnit.SECONDS);
            NavigableMap<Long, Boolean> secondResult = secondFuture.get(5, TimeUnit.SECONDS);
            assertTrue(firstResult.containsKey(1L));
            assertTrue(secondResult.containsKey(1L));
            assertTrue(secondResult.containsKey(2L));
            assertTrue(map.containsKey(1L));
            assertTrue(map.containsKey(2L));
        } finally {
            allowFirstMergeToProceed.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @Timeout(30)
    public void testConcurrentSnapshotPreservesUpdateOrder() throws Exception {
        SnapshotMap<Long, String> map = new SnapshotMap<>();
        CountDownLatch firstMergeEntered = new CountDownLatch(1);
        CountDownLatch allowFirstMergeToProceed = new CountDownLatch(1);
        AtomicBoolean blockNextPut = new AtomicBoolean(true);
        map.snapshot = createBlockingFirstPutMap(blockNextPut, firstMergeEntered, allowFirstMergeToProceed);

        map.put(1L, "v1");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<NavigableMap<Long, String>> firstFuture = executor.submit(map::snapshot);
            assertTrue(firstMergeEntered.await(5, TimeUnit.SECONDS));

            map.put(1L, "v2");
            Future<NavigableMap<Long, String>> secondFuture = executor.submit(map::snapshot);
            try {
                secondFuture.get(200, TimeUnit.MILLISECONDS);
            } catch (TimeoutException expected) {
                // Expected when the second snapshot waits for the first merge to finish.
            } finally {
                allowFirstMergeToProceed.countDown();
            }

            firstFuture.get(5, TimeUnit.SECONDS);
            NavigableMap<Long, String> secondResult = secondFuture.get(5, TimeUnit.SECONDS);
            assertEquals("v2", secondResult.get(1L));
            assertEquals("v2", map.snapshot().get(1L));
        } finally {
            allowFirstMergeToProceed.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @Timeout(30)
    public void testConcurrentSnapshotsDoNotLoseUpdates() throws Exception {
        SnapshotMap<Long, Boolean> map = new SnapshotMap<>();
        int totalKeys = 20_000;
        AtomicBoolean producerDone = new AtomicBoolean(false);
        CountDownLatch startGate = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            Future<?> producer = executor.submit(() -> {
                awaitStart(startGate);
                for (long i = 0; i < totalKeys; i++) {
                    map.put(i, true);
                }
                producerDone.set(true);
            });
            Future<?> snapshotterA = executor.submit(() -> {
                awaitStart(startGate);
                while (!producerDone.get()) {
                    map.snapshot();
                }
            });
            Future<?> snapshotterB = executor.submit(() -> {
                awaitStart(startGate);
                while (!producerDone.get()) {
                    map.snapshot();
                }
            });

            startGate.countDown();
            producer.get(15, TimeUnit.SECONDS);
            snapshotterA.get(15, TimeUnit.SECONDS);
            snapshotterB.get(15, TimeUnit.SECONDS);

            NavigableMap<Long, Boolean> finalSnapshot = map.snapshot();
            for (long i = 0; i < totalKeys; i++) {
                assertTrue(map.containsKey(i), "missing key in containsKey: " + i);
                assertTrue(finalSnapshot.containsKey(i), "missing key in final snapshot: " + i);
            }
        } finally {
            producerDone.set(true);
            startGate.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static <K, V> NavigableMap<K, V> createBlockingFirstPutMap(
            AtomicBoolean blockNextPut,
            CountDownLatch firstMergeEntered,
            CountDownLatch allowFirstMergeToProceed) {
        return new ConcurrentSkipListMap<K, V>() {
            @Override
            public V put(K key, V value) {
                if (blockNextPut.compareAndSet(true, false)) {
                    firstMergeEntered.countDown();
                    try {
                        if (!allowFirstMergeToProceed.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("timed out waiting to resume first merge");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                }
                return super.put(key, value);
            }
        };
    }

    private static void awaitStart(CountDownLatch startGate) {
        try {
            if (!startGate.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("timed out waiting for start gate");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
