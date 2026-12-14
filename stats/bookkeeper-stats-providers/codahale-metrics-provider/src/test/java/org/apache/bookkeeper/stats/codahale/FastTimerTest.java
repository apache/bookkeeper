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
package org.apache.bookkeeper.stats.codahale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.codahale.metrics.Snapshot;
import java.util.ArrayList;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for FastTimer.
 *
 */
public class FastTimerTest {

    /*
     * To simplify testing, we're over-riding the time source used by FastTimer with some
     * fake time we're incrementing manually. This speeds-up testing (we don't have to wait
     * for real seconds to elapse) and also guarantees deterministic behavior for the unit
     * test.
     */
    private static AtomicInteger mockedTime = new AtomicInteger(0);

    private int incSec() {
        return mockedTime.incrementAndGet();
    }

    private FastTimer getMockedFastTimer(int timeWindowSeconds, FastTimer.Buckets buckets) {
        return new FastTimer(timeWindowSeconds, buckets) {
            @Override
            protected int getTime() {
                return mockedTime.get();
            }
        };
    }

    @Test
    public void testMeanRate() {
        FastTimer t = getMockedFastTimer(1, FastTimer.Buckets.fine);

        t.update(10, TimeUnit.NANOSECONDS);
        assertTrue(t.getMeanRate() > 0, "should calculate mean before advancing time");

        incSec();
        assertTrue(t.getMeanRate() > 0, "should calculate mean after advancing time");
   }

    @Test
    public void testBuckets() {
        FastTimer t = new FastTimer(1, FastTimer.Buckets.fine);
        for (int b = 0; b < t.getNumberOfBuckets(); b++) {
            long lowerBound = b > 0 ? t.getBucketBound(b - 1) + 1 : 0;
            long bucketMean = t.getBucketValue(b);
            long upperBound = t.getBucketBound(b);
            System.out.println(String.format("Bucket %3d [%12d - %12d], avg=%12d",
                    b, lowerBound, upperBound, bucketMean));
            assertEquals(b, t.getBucket(lowerBound),
                    String.format("bucket for lowerBound value %d", lowerBound));
            assertEquals(b, t.getBucket(bucketMean),
                    String.format("bucket for bucketMean value %d", bucketMean));
            assertEquals(b, t.getBucket(upperBound),
                    String.format("bucket for upperBound value %d", upperBound));
            if (b > 0) {
                assertEquals(b - 1, t.getBucket(lowerBound - 1), String.format("bucket before bucket %d", b));
            }
            if (b + 1 < t.getNumberOfBuckets()) {
                assertEquals(b + 1, t.getBucket(upperBound + 1), String.format("bucket after bucket %d", b));
            }
        }
    }

    @Test
    public void testFunctional() {
        FastTimer t = getMockedFastTimer(1, FastTimer.Buckets.fine);
        for (int i = 0; i <= 10000; i++) {
            t.update(i, TimeUnit.MICROSECONDS);
        }
        incSec(); // advance mocked time to next second
        Snapshot s = t.getSnapshot();
        assertEquals(10001, t.getCount(), "FastTimer.getCount()");
        assertEquals(1, s.getMin(), "FastSnapshot.getMin()");
        assertEquals(TimeUnit.MICROSECONDS.toNanos(10000), s.getMax(), "FastSnapshot.getMax()");
        assertEquals(TimeUnit.MICROSECONDS.toNanos(5000), (long) s.getMean(), "FastSnapshot.getMean()");
        assertEquals(TimeUnit.MICROSECONDS.toNanos(5000), (long) s.getMedian(), "FastSnapshot.getMedian()");
        assertEquals(TimeUnit.MICROSECONDS.toNanos(1000), (long) s.getValue(0.1), "FastSnapshot.getValue(0.1)");
        assertEquals(TimeUnit.MICROSECONDS.toNanos(9000), (long) s.getValue(0.9), "FastSnapshot.getValue(0.9)");
        assertEquals(TimeUnit.MICROSECONDS.toNanos(9900), (long) s.getValue(0.99), "FastSnapshot.getValue(0.99)");
    }

    @Test
    public void testTimer() {
        // load definitions for testing the timer
        // following 3 array lengths must match: each element defines values for one phase
        final int[] timeRange = new int[] {   90,  190,   50,   90, 100, 100 };
        final int[] timeBase = new int[]  {   10,   10,   50,   10,   0,   0 };
        final int[] rate = new int[]      { 1000, 1000, 1000, 1000,   0,   1 };

        final int window = 5; // use a 5 second window for testing
        FastTimer t = getMockedFastTimer(window, FastTimer.Buckets.fine);
        Random r = new Random(12345); // fixed random seed for deterministic value distribution
        int phase = 0;
        int sec = 0;

        long count = 0;
        // start generating test load for each of the configured phases
        while (phase < timeRange.length) {
            for (int i = 0; i < rate[phase]; i++) {
                t.update(r.nextInt(timeRange[phase]) + timeBase[phase], TimeUnit.MILLISECONDS);
                count++;
            }
            incSec(); // advance mocked time to next second
            if (++sec % window == 0) {
                // every WINDOW seconds, check the timer values
                Snapshot s = t.getSnapshot();
                System.out.println(String.format(
                        "phase %3d: count=%10d, rate=%6.0f, min=%6.1f, avg=%6.1f, q99=%6.1f, max=%6.1f",
                        phase, t.getCount(), t.getMeanRate(), ((double) s.getMin()) / 1000000.0,
                        s.getMean() / 1000000.0, s.getValue(0.99) / 1000000.0, ((double) s.getMax()) / 1000000.0));

                // check count (events the timer has ever seen)
                assertEquals(count, t.getCount(), "FastTimer.getCount()");
                // check rate (should be precisely the configured rate)
                assertEquals(rate[phase], (int) Math.round(t.getMeanRate()), "FastTimer.getMeanRate()");
                assertEquals(rate[phase], (int) Math.round(t.getOneMinuteRate()), "FastTimer.getOneMinuteRate()");
                assertEquals(rate[phase], (int) Math.round(t.getFiveMinuteRate()), "FastTimer.getFiveMinuteRate()");
                assertEquals(rate[phase], (int) Math.round(t.getFifteenMinuteRate()),
                        "FastTimer.getFifteenMinuteRate()");
                // at rates > 1000 (with fixed seed), we know that the following checks will be successful
                if (t.getMeanRate() >= 1000) {
                    // check minimum value == lower bound
                    assertEquals(timeBase[phase], s.getMin() / 1000000, "FastSnapshot.getMin()");
                    // check maximum value == upper bound
                    assertEquals(timeBase[phase] + timeRange[phase] - 1,
                            (s.getMax() / 1000000), "FastSnapshot.getMax()");
                    // check 99th percentile == upper bound
                    assertEquals(
                            t.getBucketBound(t.getBucket(
                                    TimeUnit.MILLISECONDS.toNanos(timeBase[phase] + timeRange[phase] - 1))),
                            (long) s.getValue(0.99), "FastSnapshot.getValue(0.99)");
                    // check mean is within 10% of configured mean
                    assertEquals((timeBase[phase] + (timeRange[phase] / 2)) / 10,
                            (int) (Math.round(s.getMean() / 1000000) / 10), "FastSnapshot.getMean()");
                }

                // start next phase
                phase++;
            }
        }
    }

    @Test
    public void testTimerMultiThreaded() {
        final int window = 5; // use a 5 second window for testing
        FastTimer t = getMockedFastTimer(window, FastTimer.Buckets.fine);

        // start 10 threads, which each update the timer 1000 times
        ArrayList<Thread> threads = new ArrayList<Thread>();
        for (int i = 0; i < 10; i++) {
            Thread thread = new Thread(() -> {
                for (int j = 0; j < 1000; j++) {
                    t.update(10, TimeUnit.MILLISECONDS);
                }
            });
            threads.add(thread);
            thread.start();
        }
        // wait for 10 threads to finish
        for (Thread thread : threads) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                // ignore
            }
        }
        incSec(); // advance mocked time to next second

        assertEquals(10000, t.getCount(), "FastTimer.getCount()");
        assertEquals(2000, (int) Math.round(t.getMeanRate()), "FastTimer.getMeanRate()");

        Snapshot s = t.getSnapshot();
        assertEquals(10, s.getMin() / 1000000, "FastSnapshot.getMin()");
        assertEquals(10, (s.getMax() / 1000000), "FastSnapshot.getMax()");
        assertEquals(10, Math.round(s.getValue(0.99) / 1000000), "FastSnapshot.getValue(0.99)");
        assertEquals(10, (int) Math.round(s.getMean() / 1000000), "FastSnapshot.getMean()");
    }

    @Test
    public void testTimerNoBuckets() {
        final int window = 5; // use a 5 second window for testing
        FastTimer t = getMockedFastTimer(window, FastTimer.Buckets.none);

        for (int i = 0; i < 1000; i++) {
            t.update(10, TimeUnit.MILLISECONDS);
        }
        incSec(); // advance mocked time to next second

        assertEquals(1000, t.getCount(), "FastTimer.getCount()");
        assertEquals(200, (int) Math.round(t.getMeanRate()), "FastTimer.getMeanRate()");

        Snapshot s = t.getSnapshot();
        assertEquals(10, s.getMin() / 1000000, "FastSnapshot.getMin()");
        assertEquals(10, (s.getMax() / 1000000), "FastSnapshot.getMax()");
        assertEquals(0, Math.round(s.getValue(0.99) / 1000000), "FastSnapshot.getValue(0.99)");
        assertEquals(10, (int) Math.round(s.getMean() / 1000000), "FastSnapshot.getMean()");
    }

    @Test
    public void testSnapshotOutOfSync() {
        FastTimer t = getMockedFastTimer(1, FastTimer.Buckets.fine);
        t.update(t.getBucketBound(0) - 1, TimeUnit.NANOSECONDS); // add value to 1st bucket
        t.update(t.getBucketBound(1) - 1, TimeUnit.NANOSECONDS); // add value to 2nd bucket
        t.update(t.getBucketBound(2) - 1, TimeUnit.NANOSECONDS); // add value to 3rd bucket
        incSec(); // advance mocked time to next second
        Snapshot s1 = t.getSnapshot();
        long[] buckets = new long[t.getNumberOfBuckets()];
        buckets[0] = 1;
        buckets[1] = 1;
        buckets[2] = 1;
        Snapshot s2 = new FastSnapshot(t,
                t.getBucketBound(0) - 1,
                t.getBucketBound(2) - 1,
                t.getBucketBound(0) + t.getBucketBound(1) + t.getBucketBound(2) + 3,
                4, // count (4) is out of sync with number of recorded events in buckets (3)
                buckets);
        assertEquals(s1.getMin(), s2.getMin(), "FastSnapshot.getMin()");
        assertEquals(s1.getMax(), s2.getMax(), "FastSnapshot.getMax()");
        assertEquals((long) s1.getValue(0.95), (long) s2.getValue(0.95), "FastSnapshot.getValue(0.95)");
    }

    @Test
    public void testPercentileWithValueInHighestBucket() {
        FastTimer t = getMockedFastTimer(1, FastTimer.Buckets.fine);
        t.update(10, TimeUnit.MILLISECONDS);
        t.update(20, TimeUnit.MILLISECONDS);

        // add a value which falls into the highest bucket (which has upper bound of Long.MAX_VALUE)
        long recordedMax = t.getBucketBound(t.getNumberOfBuckets() - 2) + 1;
        t.update(recordedMax, TimeUnit.NANOSECONDS);
        incSec(); // advance mocked time to next second

        Snapshot s1 = t.getSnapshot();
        long[] buckets = new long[t.getNumberOfBuckets()];
        /* Make sure the 99th percentile is reported as the actually recorded max
        (not as upper bucket bound Long.MAX_VALUE) */
        assertEquals("s1.get99thPercentile()", recordedMax, (long) s1.get99thPercentile());
    }

}
