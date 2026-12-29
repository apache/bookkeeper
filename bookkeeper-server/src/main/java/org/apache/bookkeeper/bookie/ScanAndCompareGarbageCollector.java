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

import static org.apache.bookkeeper.common.concurrent.FutureUtils.result;

import com.google.common.collect.Sets;
import com.google.common.util.concurrent.RateLimiter;
import java.io.IOException;
import java.net.URI;
import java.util.HashSet;
import java.util.List;
import java.util.NavigableSet;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeSet;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.meta.LedgerManager.LedgerRange;
import org.apache.bookkeeper.meta.LedgerManager.LedgerRangeIterator;
import org.apache.bookkeeper.meta.LedgerManagerFactory;
import org.apache.bookkeeper.meta.LedgerUnderreplicationManager;
import org.apache.bookkeeper.meta.MetadataBookieDriver;
import org.apache.bookkeeper.meta.MetadataDrivers;
import org.apache.bookkeeper.meta.ZkLedgerUnderreplicationManager;
import org.apache.bookkeeper.meta.exceptions.MetadataException;
import org.apache.bookkeeper.meta.zk.ZKMetadataBookieDriver;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.replication.ReplicationException;
import org.apache.bookkeeper.stats.StatsLogger;
import org.apache.bookkeeper.versioning.Versioned;
import org.apache.commons.configuration2.ex.ConfigurationException;

/**
 * Garbage collector implementation using scan and compare.
 *
 * <p>
 * Garbage collection is processed as below:
 * <ul>
 * <li> fetch all existing ledgers from zookeeper or metastore according to
 * the LedgerManager, called <b>globalActiveLedgers</b>
 * <li> fetch all active ledgers from bookie server, said <b>bkActiveLedgers</b>
 * <li> loop over <b>bkActiveLedgers</b> to find those ledgers that are not in
 * <b>globalActiveLedgers</b>, do garbage collection on them.
 * </ul>
 * </p>
 */
@CustomLog
public class ScanAndCompareGarbageCollector implements GarbageCollector {

    private final LedgerManager ledgerManager;
    private final CompactableLedgerStorage ledgerStorage;
    private final ServerConfiguration conf;
    private final BookieId selfBookieAddress;
    private boolean enableGcOverReplicatedLedger;
    private final long gcOverReplicatedLedgerIntervalMillis;
    private long lastOverReplicatedLedgerGcTimeMillis;
    private final boolean verifyMetadataOnGc;
    private int activeLedgerCounter;
    private StatsLogger statsLogger;
    private final int maxConcurrentRequests;
    private final RateLimiter gcMetadataOpRateLimiter;

    public ScanAndCompareGarbageCollector(LedgerManager ledgerManager, CompactableLedgerStorage ledgerStorage,
            ServerConfiguration conf, StatsLogger statsLogger) throws IOException {
        this.ledgerManager = ledgerManager;
        this.ledgerStorage = ledgerStorage;
        this.conf = conf;
        this.statsLogger = statsLogger;
        this.selfBookieAddress = BookieImpl.getBookieId(conf);

        this.gcOverReplicatedLedgerIntervalMillis = conf.getGcOverreplicatedLedgerWaitTimeMillis();
        this.lastOverReplicatedLedgerGcTimeMillis = System.currentTimeMillis();
        if (gcOverReplicatedLedgerIntervalMillis > 0) {
            this.enableGcOverReplicatedLedger = true;
        }
        this.maxConcurrentRequests = conf.getGcOverreplicatedLedgerMaxConcurrentRequests();
        log.info()
                .attr("enableGcOverReplicatedLedger", enableGcOverReplicatedLedger)
                .attr("gcOverReplicatedLedgerIntervalMillis", gcOverReplicatedLedgerIntervalMillis)
                .attr("maxConcurrentRequests", maxConcurrentRequests)
                .log("Over Replicated Ledger Deletion");

        verifyMetadataOnGc = conf.getVerifyMetadataOnGC();
        this.gcMetadataOpRateLimiter = RateLimiter.create(conf.getGcMetadataOpRateLimit());

        this.activeLedgerCounter = 0;
    }

    public int getNumActiveLedgers() {
        return activeLedgerCounter;
    }

    @Override
    public void gc(GarbageCleaner garbageCleaner) {
        if (null == ledgerManager) {
            // if ledger manager is null, the bookie is not started to connect to metadata store.
            // so skip garbage collection
            return;
        }

        try {
            checkInterrupted();
            // Get a set of all ledgers on the bookie
            NavigableSet<Long> bkActiveLedgers = Sets.newTreeSet(ledgerStorage.getActiveLedgersInRange(0,
                    Long.MAX_VALUE));
            this.activeLedgerCounter = bkActiveLedgers.size();

            long curTime = System.currentTimeMillis();
            boolean checkOverreplicatedLedgers = (enableGcOverReplicatedLedger && curTime
                    - lastOverReplicatedLedgerGcTimeMillis > gcOverReplicatedLedgerIntervalMillis);
            if (checkOverreplicatedLedgers) {
                log.info()
                        .attr("activeLedgerCounter", activeLedgerCounter)
                        .log("Start removing over-replicated ledgers. activeLedgerCounter=");

                // remove all the overreplicated ledgers from the local bookie
                Set<Long> overReplicatedLedgers = removeOverReplicatedLedgers(bkActiveLedgers, garbageCleaner);
                if (overReplicatedLedgers.isEmpty()) {
                    log.info("No over-replicated ledgers found.");
                } else {
                    log.info()
                            .attr("overReplicatedLedgers", overReplicatedLedgers)
                            .log("Removed over-replicated ledgers");
                }
                lastOverReplicatedLedgerGcTimeMillis = System.currentTimeMillis();
            }

            // Iterate over all the ledger on the metadata store
            checkInterrupted();
            long zkOpTimeoutMs = this.conf.getZkTimeout() * 2L;
            LedgerRangeIterator ledgerRangeIterator = ledgerManager
                    .getLedgerRanges(zkOpTimeoutMs);
            Set<Long> ledgersInMetadata = null;
            long start;
            long end = -1;
            boolean done = false;
            AtomicBoolean isBookieInEnsembles = new AtomicBoolean(false);
            Versioned<LedgerMetadata> metadata = null;
            while (!done) {
                start = end + 1;
                gcMetadataOpRateLimiter.acquire();
                checkInterrupted();
                if (ledgerRangeIterator.hasNext()) {
                    LedgerRange lRange = ledgerRangeIterator.next();
                    ledgersInMetadata = lRange.getLedgers();
                    end = lRange.end();
                } else {
                    ledgersInMetadata = new TreeSet<>();
                    end = Long.MAX_VALUE;
                    done = true;
                }

                Iterable<Long> subBkActiveLedgers = bkActiveLedgers.subSet(start, true, end, true);
                log.debug()
                        .attr("ledgersInMetadata", ledgersInMetadata)
                        .attr("subBkActiveLedgers", subBkActiveLedgers)
                        .log("Active ledgers in metadata and bookie");
                for (Long bkLid : subBkActiveLedgers) {
                    checkInterrupted();
                    if (!ledgersInMetadata.contains(bkLid)) {
                        if (verifyMetadataOnGc) {
                            isBookieInEnsembles.set(false);
                            metadata = null;
                            int rc = BKException.Code.OK;
                            try {
                                gcMetadataOpRateLimiter.acquire();
                                checkInterrupted();
                                metadata = result(ledgerManager.readLedgerMetadata(bkLid), zkOpTimeoutMs,
                                        TimeUnit.MILLISECONDS);
                            } catch (BKException | TimeoutException e) {
                                if (e instanceof BKException) {
                                    rc = ((BKException) e).getCode();
                                } else {
                                    log.warn()
                                            .attr("bkLid", bkLid)
                                            .exceptionMessage(e)
                                            .log("Time-out while fetching metadata for Ledger");

                                    continue;
                                }
                            }
                            // check bookie should be part of ensembles in one
                            // of the segment else ledger should be deleted from
                            // local storage
                            if (metadata != null && metadata.getValue() != null) {
                                metadata.getValue().getAllEnsembles().forEach((entryId, ensembles) -> {
                                    if (ensembles != null && ensembles.contains(selfBookieAddress)) {
                                        isBookieInEnsembles.set(true);
                                    }
                                });
                                if (isBookieInEnsembles.get()) {
                                    continue;
                                }
                            } else if (rc != BKException.Code.NoSuchLedgerExistsOnMetadataServerException) {
                                log.warn()
                                        .attr("bkLid", bkLid)
                                        .attr("rc", rc)
                                        .log("Ledger missing in metadata list, "
                                                + "but ledgerManager returned unexpected rc");
                                continue;
                            }
                        }
                        garbageCleaner.clean(bkLid);
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            // ignore exception, collecting garbage next time
            log.warn().exception(t).log("Exception when iterating over the metadata");
        }
    }

    private record LedgerMetadataResult(long ledgerId, Versioned<LedgerMetadata> metadata, Throwable error) { }

    private Set<Long> removeOverReplicatedLedgers(Set<Long> bkActiveLedgers, GarbageCleaner garbageCleaner)
            throws Exception {
        Set<Long> overReplicatedLedgers = new HashSet<>();
        long metadataTimeoutMs = conf.getZkTimeout() * 2L;
        try (MetadataBookieDriver driver = newMetadataDriver()) {
            boolean ownsZkSession = driver.getClass() == ZKMetadataBookieDriver.class;
            try {
                driver.initialize(conf, statsLogger);
                try (LedgerManagerFactory factory = driver.getLedgerManagerFactory()) {
                    LedgerUnderreplicationManager lum = factory.newLedgerUnderreplicationManager();
                    boolean useZkSessionForCancellation = ownsZkSession
                            && lum.getClass() == ZkLedgerUnderreplicationManager.class;
                    try (AutoCloseable lockManagerCleanup = () -> {
                        // Closing the dedicated session releases its ephemeral locks. During cancellation,
                        // avoid retrying one delete per lock against a disconnected metadata store.
                        if (!useZkSessionForCancellation || !Thread.currentThread().isInterrupted()) {
                            lum.close();
                        }
                    }) {
                        try {
                            scanOverReplicatedLedgers(bkActiveLedgers, garbageCleaner, lum, metadataTimeoutMs,
                                    overReplicatedLedgers);
                        } catch (InterruptedException e) {
                            if (useZkSessionForCancellation) {
                                Thread.currentThread().interrupt();
                            }
                            throw e;
                        }
                    }
                }
            } catch (InterruptedException e) {
                if (ownsZkSession) {
                    Thread.currentThread().interrupt();
                }
                throw e;
            }
        } catch (MetadataException e) {
            throw new BookieException.MetadataStoreException("Failed to initialize metadata bookie driver", e);
        }
        bkActiveLedgers.removeAll(overReplicatedLedgers);
        return overReplicatedLedgers;
    }

    private void scanOverReplicatedLedgers(Set<Long> bkActiveLedgers, GarbageCleaner garbageCleaner,
                                           LedgerUnderreplicationManager lum, long metadataTimeoutMs,
                                           Set<Long> overReplicatedLedgers) throws InterruptedException {
        BlockingQueue<LedgerMetadataResult> completedReads = new LinkedBlockingQueue<>();
        int pendingReads = 0;
        for (long ledgerId : bkActiveLedgers) {
            LedgerMetadataResult result;
            while ((result = completedReads.poll()) != null) {
                finishOverReplicatedCheck(result, garbageCleaner, lum, overReplicatedLedgers);
                pendingReads--;
            }
            // The precheck avoids acquiring a replication lock when the ledger cannot be deleted.
            if (isOverReplicated(ledgerId, metadataTimeoutMs)) {
                if (pendingReads > 0 && pendingReads >= maxConcurrentRequests) {
                    finishOverReplicatedCheck(completedReads.take(), garbageCleaner, lum, overReplicatedLedgers);
                    pendingReads--;
                }
                if (startOverReplicatedCheck(ledgerId, lum, completedReads)) {
                    pendingReads++;
                }
            }
        }
        while (pendingReads > 0) {
            finishOverReplicatedCheck(completedReads.take(), garbageCleaner, lum, overReplicatedLedgers);
            pendingReads--;
        }
        checkInterrupted();
    }

    private boolean isOverReplicated(long ledgerId, long metadataTimeoutMs) throws InterruptedException {
        gcMetadataOpRateLimiter.acquire();
        checkInterrupted();
        try {
            Versioned<LedgerMetadata> metadata = ledgerManager.readLedgerMetadata(ledgerId)
                    .get(metadataTimeoutMs, TimeUnit.MILLISECONDS);
            return isNotBookieIncludedInLedgerEnsembles(metadata);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            logMetadataFailure(ledgerId, e);
            return false;
        }
    }

    private boolean startOverReplicatedCheck(long ledgerId, LedgerUnderreplicationManager lum,
                                             BlockingQueue<LedgerMetadataResult> completedReads)
            throws InterruptedException {
        boolean lockAcquired = false;
        try {
            checkInterrupted();
            if (lum.isLedgerBeingReplicated(ledgerId)) {
                return false;
            }
            checkInterrupted();
            // Keep the ensemble from changing while it is being checked for deletion.
            lum.acquireUnderreplicatedLedger(ledgerId);
            lockAcquired = true;
            gcMetadataOpRateLimiter.acquire();
            checkInterrupted();
            // Metadata threads only publish results. The GC worker owns the lock and storage access.
            ledgerManager.readLedgerMetadata(ledgerId).whenComplete((metadata, error) ->
                    completedReads.add(new LedgerMetadataResult(ledgerId, metadata, error)));
            return true;
        } catch (ReplicationException | RuntimeException e) {
            checkMetadataInterrupted(e);
            if (lockAcquired) {
                releaseLedgerLock(lum, ledgerId);
            }
            log.error().exception(e).attr("ledgerId", ledgerId).log("Failed to check ledger for over-replication");
            return false;
        }
    }

    private void finishOverReplicatedCheck(LedgerMetadataResult result, GarbageCleaner garbageCleaner,
                                           LedgerUnderreplicationManager lum, Set<Long> overReplicatedLedgers)
            throws InterruptedException {
        checkInterrupted();
        long ledgerId = result.ledgerId();
        try {
            if (result.error() != null) {
                logMetadataFailure(ledgerId, result.error());
            } else if (isNotBookieIncludedInLedgerEnsembles(result.metadata())) {
                overReplicatedLedgers.add(ledgerId);
                garbageCleaner.clean(ledgerId);
            }
        } catch (RuntimeException e) {
            log.error().exception(e).attr("ledgerId", ledgerId).log("Failed to check ledger for over-replication");
        } finally {
            releaseLedgerLock(lum, ledgerId);
        }
    }

    private static void checkInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
    }

    private static void checkMetadataInterrupted(Exception e) throws InterruptedException {
        checkInterrupted();
        if (e.getCause() instanceof InterruptedException interrupted) {
            throw interrupted;
        }
    }

    private static void releaseLedgerLock(LedgerUnderreplicationManager lum, long ledgerId)
            throws InterruptedException {
        checkInterrupted();
        try {
            lum.releaseUnderreplicatedLedger(ledgerId);
        } catch (ReplicationException | RuntimeException e) {
            checkMetadataInterrupted(e);
            log.error().exception(e).attr("ledgerId", ledgerId).log("Failed to release underreplicated ledger lock");
        }
    }

    private static void logMetadataFailure(long ledgerId, Throwable error) {
        if ((error instanceof CompletionException || error instanceof ExecutionException) && error.getCause() != null) {
            error = error.getCause();
        }
        if (!(error instanceof BKException.BKNoSuchLedgerExistsOnMetadataServerException)
                && !(error instanceof CancellationException)) {
            log.warn().exception(error).attr("ledgerId", ledgerId).log("Failed to get metadata for ledger");
        }
    }

    private MetadataBookieDriver newMetadataDriver() throws BookieException {
        try {
            return MetadataDrivers.getBookieDriver(URI.create(conf.getMetadataServiceUri()));
        } catch (ConfigurationException e) {
            throw new BookieException.BookieIllegalOpException(e);
        }
    }

    private boolean isNotBookieIncludedInLedgerEnsembles(Versioned<LedgerMetadata> metadata) {
        // do not delete a ledger that is not closed, since the ensemble might
        // change again and include the current bookie while we are deleting it
        if (!metadata.getValue().isClosed()) {
            return false;
        }

        SortedMap<Long, ? extends List<BookieId>> ensembles =
                metadata.getValue().getAllEnsembles();
        for (List<BookieId> ensemble : ensembles.values()) {
            // check if this bookie is supposed to have this ledger
            if (ensemble.contains(selfBookieAddress)) {
                return false;
            }
        }

        return true;
    }
}
