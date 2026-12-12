/*
 *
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
 *
 */

package org.apache.bookkeeper.bookie;

import static org.apache.bookkeeper.bookie.DefaultEntryLogger.INVALID_LID;
import static org.apache.bookkeeper.bookie.DefaultEntryLogger.UNASSIGNED_LEDGERID;

import io.netty.buffer.ByteBuf;
import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.CustomLog;
import org.apache.bookkeeper.bookie.DefaultEntryLogger.BufferedLogChannel;
import org.apache.bookkeeper.bookie.LedgerDirsManager.LedgerDirsListener;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.util.IOUtils;

@CustomLog
class EntryLogManagerForSingleEntryLog extends EntryLogManagerBase {

    private volatile BufferedLogChannel activeLogChannel;
    private long logIdBeforeFlush = INVALID_LID;
    // Guarded by this. A drained sorted memtable may still live in the active log after
    // a failed rotation, or after a flush that did not require an immediate checkpoint.
    private boolean activeLogNeedsCheckpoint;
    private boolean checkpointRotationPending;
    private long sortedWriteVersion;
    // Guarded by flushLock. These channels are durable and must not be forced again
    // if close released their buffers before reporting an error.
    private final List<BufferedLogChannel> flushedLogChannelsPendingClose = new LinkedList<>();
    private final AtomicBoolean shouldCreateNewEntryLog = new AtomicBoolean(false);
    private final DefaultEntryLogger.RecentEntryLogsStatus recentlyCreatedEntryLogsStatus;

    EntryLogManagerForSingleEntryLog(ServerConfiguration conf, LedgerDirsManager ledgerDirsManager,
            EntryLoggerAllocator entryLoggerAllocator, List<DefaultEntryLogger.EntryLogListener> listeners,
            DefaultEntryLogger.RecentEntryLogsStatus recentlyCreatedEntryLogsStatus) {
        super(conf, ledgerDirsManager, entryLoggerAllocator, listeners);
        this.rotatedLogChannels = new LinkedList<BufferedLogChannel>();
        this.recentlyCreatedEntryLogsStatus = recentlyCreatedEntryLogsStatus;
        // Register listener for disk full notifications.
        ledgerDirsManager.addLedgerDirsListener(getLedgerDirsListener());
    }

    private LedgerDirsListener getLedgerDirsListener() {
        return new LedgerDirsListener() {
            @Override
            public void diskFull(File disk) {
                // If the current entry log disk is full, then create new
                // entry log.
                BufferedLogChannel currentActiveLogChannel = activeLogChannel;
                if (currentActiveLogChannel != null
                        && currentActiveLogChannel.getLogFile().getParentFile().equals(disk)) {
                    shouldCreateNewEntryLog.set(true);
                }
            }

            @Override
            public void diskAlmostFull(File disk) {
                // If the current entry log disk is almost full, then create new entry
                // log.
                BufferedLogChannel currentActiveLogChannel = activeLogChannel;
                if (currentActiveLogChannel != null
                        && currentActiveLogChannel.getLogFile().getParentFile().equals(disk)) {
                    shouldCreateNewEntryLog.set(true);
                }
            }
        };
    }

    @Override
    public synchronized long addEntry(long ledger, ByteBuf entry, boolean rollLog) throws IOException {
        long location = super.addEntry(ledger, entry, rollLog);
        if (!rollLog) {
            activeLogNeedsCheckpoint = true;
            sortedWriteVersion++;
        }
        return location;
    }

    @Override
    synchronized BufferedLogChannel getCurrentLogForLedgerForAddEntry(long ledgerId, int entrySize,
            boolean rollLog) throws IOException {
        if (null == activeLogChannel) {
            // log channel can be null because the file is deferred to be created
            createNewLog(UNASSIGNED_LEDGERID, "because current active log channel has not initialized yet");
            return activeLogChannel;
        }

        boolean reachEntryLogLimit = rollLog ? reachEntryLogLimit(activeLogChannel, entrySize)
                : readEntryLogHardLimit(activeLogChannel, entrySize);
        // Create new log if logSizeLimit reached or current disk is full
        boolean createNewLog = shouldCreateNewEntryLog.get();
        if (createNewLog || reachEntryLogLimit) {
            if (activeLogChannel != null) {
                flushAndForceWriteIfRegularFlush(activeLogChannel, false);
            }
            createNewLog(UNASSIGNED_LEDGERID,
                ": createNewLog = " + createNewLog + ", reachEntryLogLimit = " + reachEntryLogLimit);
            // Reset the flag
            if (createNewLog) {
                shouldCreateNewEntryLog.set(false);
            }
        }
        return activeLogChannel;
    }

    @Override
    synchronized void createNewLog(long ledgerId) throws IOException {
        super.createNewLog(ledgerId);
    }

    @Override
    public synchronized void setCurrentLogForLedgerAndAddToRotate(long ledgerId, BufferedLogChannel logChannel) {
        BufferedLogChannel hasToRotateLogChannel = activeLogChannel;
        activeLogChannel = logChannel;
        if (hasToRotateLogChannel != null) {
            rotatedLogChannels.add(hasToRotateLogChannel);
        }
        // A checkpoint now finds all earlier sorted writes in the rotated queue.
        activeLogNeedsCheckpoint = false;
        checkpointRotationPending = false;
    }

    @Override
    public BufferedLogChannel getCurrentLogForLedger(long ledgerId) {
        return activeLogChannel;
    }

    @Override
    public BufferedLogChannel getCurrentLogIfPresent(long entryLogId) {
        BufferedLogChannel activeLogChannelTemp = activeLogChannel;
        if ((activeLogChannelTemp != null) && (activeLogChannelTemp.getLogId() == entryLogId)) {
            return activeLogChannelTemp;
        }
        return null;
    }

    @Override
    public File getDirForNextEntryLog(List<File> writableLedgerDirs) {
        Collections.shuffle(writableLedgerDirs);
        return writableLedgerDirs.get(0);
    }

    @Override
    public void checkpoint() throws IOException {
        synchronized (flushLock) {
            flushRotatedLogs();
        }
    }

    public long getCurrentLogId() {
        BufferedLogChannel currentActiveLogChannel = activeLogChannel;
        if (currentActiveLogChannel != null) {
            return currentActiveLogChannel.getLogId();
        } else {
            return DefaultEntryLogger.UNINITIALIZED_LOG_ID;
        }
    }

    @Override
    public void flushCurrentLogs() throws IOException {
        BufferedLogChannel currentActiveLogChannel;
        long writeVersionBeforeFlush;
        synchronized (this) {
            currentActiveLogChannel = activeLogChannel;
            writeVersionBeforeFlush = sortedWriteVersion;
        }
        if (currentActiveLogChannel != null) {
            /**
             * flushCurrentLogs method is called during checkpoint, so
             * metadata of the file also should be force written.
             */
            flushLogChannel(currentActiveLogChannel, true);
            synchronized (this) {
                if (activeLogChannel == currentActiveLogChannel && sortedWriteVersion == writeVersionBeforeFlush) {
                    activeLogNeedsCheckpoint = false;
                    checkpointRotationPending = false;
                }
            }
        }
    }

    @Override
    void flushRotatedLogs() throws IOException {
        closeFlushedLogChannels();
        List<BufferedLogChannel> channels = null;
        synchronized (this) {
            channels = rotatedLogChannels;
            rotatedLogChannels = new LinkedList<BufferedLogChannel>();
        }
        if (null == channels) {
            return;
        }
        Iterator<BufferedLogChannel> chIter = channels.iterator();
        try {
            while (chIter.hasNext()) {
                BufferedLogChannel channel = chIter.next();
                flushAndForceWrite(channel, true);
                // Keep a successfully forced channel separate from channels which still
                // need force, since close can fail after releasing the write buffer.
                chIter.remove();
                flushedLogChannelsPendingClose.add(channel);
                closeFlushedLogChannels();
            }
        } catch (IOException ioe) {
            // A close failure must also preserve every later, still unflushed channel.
            synchronized (this) {
                if (null == rotatedLogChannels) {
                    rotatedLogChannels = channels;
                } else {
                    rotatedLogChannels.addAll(0, channels);
                }
            }
            throw ioe;
        }
    }

    private void closeFlushedLogChannels() throws IOException {
        Iterator<BufferedLogChannel> chIter = flushedLogChannelsPendingClose.iterator();
        while (chIter.hasNext()) {
            BufferedLogChannel channel = chIter.next();
            channel.close();
            chIter.remove();
            recentlyCreatedEntryLogsStatus.flushRotatedEntryLog(channel.getLogId());
            log.info().attr("logId", channel.getLogId()).log("Synced entry logger to disk.");
        }
    }

    @Override
    public void close() throws IOException {
        if (activeLogChannel != null) {
            activeLogChannel.close();
        }
    }

    @Override
    public void forceClose() {
        synchronized (flushLock) {
            IOUtils.close(log, activeLogChannel);
            List<BufferedLogChannel> rotatedChannels;
            synchronized (this) {
                rotatedChannels = rotatedLogChannels;
                rotatedLogChannels = new LinkedList<BufferedLogChannel>();
            }
            if (rotatedChannels != null) {
                for (BufferedLogChannel channel : rotatedChannels) {
                    IOUtils.close(log, channel);
                }
            }
            for (BufferedLogChannel channel : flushedLogChannelsPendingClose) {
                IOUtils.close(log, channel);
            }
            flushedLogChannelsPendingClose.clear();
        }
    }

    @Override
    public synchronized void prepareEntryMemTableFlush() {
        logIdBeforeFlush = getCurrentLogId();
    }

    @Override
    public synchronized boolean commitEntryMemTableFlush() throws IOException {
        long logIdAfterFlush = getCurrentLogId();
        /*
         * in any case that an entry log reaches the limit, we roll the log
         * and start checkpointing. if a memory table is flushed spanning
         * over two entry log files, we also roll log. this is for
         * performance consideration: since we don't wanna checkpoint a new
         * log file that ledger storage is writing to.
         */
        if (checkpointRotationPending || reachEntryLogLimit(activeLogChannel, 0L)
                || logIdAfterFlush != logIdBeforeFlush) {
            checkpointRotationPending = true;
            log.info("Rolling entry logger since it reached size limitation");
            createNewLog(UNASSIGNED_LEDGERID,
                "due to reaching log limit after flushing memtable : logIdBeforeFlush = "
                    + logIdBeforeFlush + ", logIdAfterFlush = " + logIdAfterFlush);
            return true;
        }
        return false;
    }

    @Override
    public synchronized void prepareSortedLedgerStorageCheckpoint(long numBytesFlushed) throws IOException {
        if (numBytesFlushed > 0) {
            activeLogNeedsCheckpoint = true;
        }
        if (activeLogNeedsCheckpoint || checkpointRotationPending) {
            checkpointRotationPending = true;
            // if bytes are added between previous flush and this checkpoint,
            // it means bytes might live at current active entry log, we need
            // roll current entry log and then issue checkpoint to underlying
            // interleaved ledger storage.
            createNewLog(UNASSIGNED_LEDGERID,
                "due to preparing checkpoint : numBytesFlushed = " + numBytesFlushed);
        }
    }

    @Override
    public DefaultEntryLogger.BufferedLogChannel createNewLogForCompaction() throws IOException {
        BufferedLogChannel newLogForCompaction = entryLoggerAllocator.createNewLogForCompaction(
                selectDirForNextEntryLog());
        entryLoggerAllocator.setWritingCompactingLogId(newLogForCompaction.getLogId());
        return newLogForCompaction;
    }
}
