/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership. The ASF
 * licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package org.apache.bookkeeper.stats.prometheus;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.netty.util.concurrent.FastThreadLocal;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Unit test of {@link DataSketchesOpStatsLogger}.
 */
public class TestDataSketchesOpStatsLogger {

    @Test
    public void testClearedThreadLocalsReuseThreadData() {
        DataSketchesOpStatsLogger logger = new DataSketchesOpStatsLogger(Collections.emptyMap());
        for (int i = 0; i < 100; i++) {
            logger.registerSuccessfulEvent(1, TimeUnit.MILLISECONDS);
            // Drop this thread's thread locals without FastThreadLocal.onRemoval, as
            // ForkJoinPool.commonPool() workers do before each top-level task since JDK 24.
            FastThreadLocal.destroy();
        }
        assertEquals(1, logger.threadDataCount());
        logger.rotateLatencyCollection();
        assertEquals(100, logger.getCount(true));
        assertEquals(1.0, logger.getQuantileValue(true, 0.5), 0.0);
    }

    @Test
    public void testCommonPoolTasksShareThreadData() throws Exception {
        DataSketchesOpStatsLogger logger = new DataSketchesOpStatsLogger(Collections.emptyMap());
        Set<Thread> threads = ConcurrentHashMap.newKeySet();
        for (int i = 0; i < 1000; i++) {
            ForkJoinPool.commonPool().submit(() -> {
                threads.add(Thread.currentThread());
                logger.registerSuccessfulEvent(1, TimeUnit.MILLISECONDS);
            }).get();
        }
        assertEquals(threads.size(), logger.threadDataCount());
        logger.rotateLatencyCollection();
        assertEquals(1000, logger.getCount(true));
    }

    @Test
    public void testEndedThreadDataIsDropped() throws Exception {
        DataSketchesOpStatsLogger logger = new DataSketchesOpStatsLogger(Collections.emptyMap());
        Thread thread = new Thread(() -> logger.registerSuccessfulEvent(2, TimeUnit.MILLISECONDS));
        thread.start();
        thread.join();
        assertEquals(1, logger.threadDataCount());
        logger.rotateLatencyCollection();
        // The ended thread's last value still counts once, then its data goes.
        assertEquals(2.0, logger.getQuantileValue(true, 0.5), 0.0);
        assertEquals(0, logger.threadDataCount());
    }
}
