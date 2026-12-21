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
package org.apache.bookkeeper.common.allocator;

import io.netty.buffer.ByteBufAllocator;
import java.util.function.Consumer;

/**
 * A ByteBufAllocatr interface with a OOM handler.
 */
public interface ByteBufAllocatorWithOomHandler extends ByteBufAllocator {
    void setOomHandler(Consumer<OutOfMemoryError> handler);

    /**
     * Returns the cumulative number of direct buffer allocation failures that were recovered by allocating a heap
     * buffer instead.
     *
     * <p>The count increases only when the fallback heap allocation succeeds. Implementations that do not track this
     * statistic return {@code 0}.
     *
     * @return the number of successful direct-to-heap fallbacks since this allocator was created
     */
    default long getHeapFallbackCount() {
        return 0;
    }
}
