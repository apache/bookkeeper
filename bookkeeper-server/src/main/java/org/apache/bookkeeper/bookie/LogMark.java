/**
 * Copyright The Apache Software Foundation
 *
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
package org.apache.bookkeeper.bookie;

import java.nio.ByteBuffer;

/**
 * Journal stream position.
 */
public class LogMark {
    long logFileId;
    long logFileOffset;

    public static final LogMark MAX_VALUE = new LogMark(Long.MAX_VALUE, Long.MAX_VALUE);

    public LogMark() {
        setLogMark(0, 0);
    }

    public LogMark(LogMark other) {
        setLogMark(other);
    }

    public LogMark(long logFileId, long logFileOffset) {
        setLogMark(logFileId, logFileOffset);
    }

    public synchronized long getLogFileId() {
        return logFileId;
    }

    public synchronized long getLogFileOffset() {
        return logFileOffset;
    }

    /**
     * Atomically captures a consistent snapshot of this {@link LogMark}.
     *
     * @return a new {@link LogMark} with the same {@code (logFileId, logFileOffset)} pair
     */
    public synchronized LogMark snapshot() {
        return new LogMark(logFileId, logFileOffset);
    }

    public synchronized void readLogMark(ByteBuffer bb) {
        logFileId = bb.getLong();
        logFileOffset = bb.getLong();
    }

    public synchronized void writeLogMark(ByteBuffer bb) {
        bb.putLong(logFileId);
        bb.putLong(logFileOffset);
    }

    public synchronized void setLogMark(long logFileId, long logFileOffset) {
        this.logFileId = logFileId;
        this.logFileOffset = logFileOffset;
    }

    /**
     * Atomically copies {@code (logFileId, logFileOffset)} from {@code other} into this {@link LogMark}.
     *
     * <p>Locks {@code other} and {@code this} sequentially (never nested) to avoid lock-order deadlock.
     */
    public void setLogMark(LogMark other) {
        long id;
        long offset;
        synchronized (other) {
            id = other.getLogFileId();
            offset = other.getLogFileOffset();
        }
        setLogMark(id, offset);
    }

    public int compare(LogMark other) {
        long thisId;
        long thisOffset;
        synchronized (this) {
            thisId = getLogFileId();
            thisOffset = getLogFileOffset();
        }
        long otherId;
        long otherOffset;
        synchronized (other) {
            otherId = other.getLogFileId();
            otherOffset = other.getLogFileOffset();
        }
        int ret = Long.compare(thisId, otherId);
        if (ret == 0) {
            ret = Long.compare(thisOffset, otherOffset);
        }
        return ret;
    }

    @Override
    public synchronized String toString() {
        StringBuilder sb = new StringBuilder();

        sb.append("LogMark: logFileId - ").append(logFileId)
                .append(" , logFileOffset - ").append(logFileOffset);

        return sb.toString();
    }
}
