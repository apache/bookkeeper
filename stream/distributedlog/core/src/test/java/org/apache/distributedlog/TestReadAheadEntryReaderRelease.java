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
package org.apache.distributedlog;

import static org.junit.Assert.assertEquals;

import com.google.common.base.Ticker;
import com.google.common.collect.Lists;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.stats.AlertStatsLogger;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.distributedlog.util.Utils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for releasing the entries cached by {@link ReadAheadEntryReader}.
 */
public class TestReadAheadEntryReaderRelease {

    private DistributedLogConfiguration conf;
    private OrderedScheduler scheduler;

    @Before
    public void setup() {
        conf = new DistributedLogConfiguration();
        conf.setReadAheadMaxRecords(5);
        conf.setReaderIdleWarnThresholdMillis(Integer.MAX_VALUE);
        scheduler = OrderedScheduler.newSchedulerBuilder()
                .name("test-read-ahead-entry-reader-release")
                .numThreads(1)
                .build();
    }

    @After
    public void teardown() {
        if (null != scheduler) {
            scheduler.shutdown();
        }
    }

    private static Entry.Reader newEntryReader(long entryId, final AtomicInteger numReleased) {
        return new Entry.Reader() {
            @Override
            public long getLSSN() {
                return 1L;
            }

            @Override
            public long getEntryId() {
                return entryId;
            }

            @Override
            public LogRecordWithDLSN nextRecord() {
                return null;
            }

            @Override
            public boolean skipTo(long txId) {
                return false;
            }

            @Override
            public boolean skipTo(DLSN dlsn) {
                return false;
            }

            @Override
            public void release() {
                numReleased.incrementAndGet();
            }
        };
    }

    @Test(timeout = 60000)
    public void testQueuedEntriesAreReleasedOnClose() throws Exception {
        ReadAheadEntryReader readAheadEntryReader = new ReadAheadEntryReader(
                "test-stream",
                DLSN.InitialDLSN,
                conf,
                null,
                null,
                scheduler,
                Ticker.systemTicker(),
                new AlertStatsLogger(NullStatsLogger.INSTANCE, "test-alert"));

        final AtomicInteger numReleased = new AtomicInteger(0);
        List<Entry.Reader> entries = Lists.newArrayList();
        for (int i = 0; i < 3; i++) {
            entries.add(newEntryReader(i, numReleased));
        }
        readAheadEntryReader.onSuccess(entries);
        assertEquals("entries should be cached in the read ahead queue",
                3, readAheadEntryReader.getNumCachedEntries());

        Utils.close(readAheadEntryReader);
        assertEquals("all unread queued entries should be released on close",
                3, numReleased.get());
    }
}
