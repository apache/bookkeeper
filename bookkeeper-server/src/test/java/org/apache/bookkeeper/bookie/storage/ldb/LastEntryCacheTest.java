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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.bookkeeper.bookie.storage.ldb;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/**
 * Unit test for {@link LastEntryCache}.
 */
public class LastEntryCacheTest {

    @Test
    public void testMissReturnsMinusOne() {
        assertEquals(-1, new LastEntryCache(10).get(1));
    }

    @Test
    public void testPutKeepsHighestValue() {
        LastEntryCache cache = new LastEntryCache(10);
        cache.putIfNewer(1, 5);
        cache.putIfNewer(1, 3);
        assertEquals(5, cache.get(1));
        cache.putIfNewer(1, 9);
        assertEquals(9, cache.get(1));
    }

    @Test
    public void testRemove() {
        LastEntryCache cache = new LastEntryCache(10);
        cache.putIfNewer(1, 5);
        cache.remove(1);
        assertEquals(-1, cache.get(1));
    }

    @Test
    public void testCapIsStrictAndCacheKeepsWorking() {
        int cap = 100;
        LastEntryCache cache = new LastEntryCache(cap);
        for (long l = 0; l < 10_000; l++) {
            cache.putIfNewer(l, l);
        }
        int present = 0;
        for (long l = 0; l < 10_000; l++) {
            if (cache.get(l) >= 0) {
                present++;
            }
        }
        // never grows past the cap (strict bound), but is not wiped either
        assertTrue("cached " + present, present <= cap);
        assertTrue("cached " + present, present > cap / 2);
        // and keeps accepting new ledgers afterwards
        cache.putIfNewer(1_000_000, 7);
        assertEquals(7, cache.get(1_000_000));
    }
}
