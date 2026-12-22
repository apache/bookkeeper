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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

/**
 * Bounded in-memory map of ledgerId to last entry id, evicting with Caffeine (W-TinyLFU).
 *
 * <p>Eviction is performed on the calling thread so that the configured maximum size is a strict bound.
 * This class only decides <i>what to keep</i>; correctness against concurrent readers and writers is the
 * responsibility of {@link EntryLocationIndex}, which must tolerate an entry disappearing at any time.
 */
class LastEntryCache {

    private final Cache<Long, Long> cache;

    LastEntryCache(long maxSize) {
        this.cache = Caffeine.newBuilder()
                .maximumSize(maxSize)
                .executor(Runnable::run)
                .build();
    }

    /** Returns the cached last entry id of the ledger, or -1 if it is not cached. */
    long get(long ledgerId) {
        Long entryId = cache.getIfPresent(ledgerId);
        return entryId == null ? -1 : entryId;
    }

    /** Sets the cached value to max(current, entryId). */
    void putIfNewer(long ledgerId, long entryId) {
        cache.asMap().merge(ledgerId, entryId, Math::max);
    }

    void remove(long ledgerId) {
        cache.invalidate(ledgerId);
    }
}
