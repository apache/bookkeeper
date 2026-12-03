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
package org.apache.bookkeeper.replication;

import static org.apache.bookkeeper.replication.ReplicationStats.AUDITOR_SCOPE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.beust.jcommander.internal.Lists;
import com.beust.jcommander.internal.Sets;
import com.google.common.collect.Maps;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeperAdmin;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.meta.LedgerUnderreplicationManager;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.stats.OpStatsLogger;
import org.apache.bookkeeper.test.TestStatsProvider;
import org.apache.bookkeeper.versioning.LongVersion;
import org.apache.bookkeeper.versioning.Versioned;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit test {@link AuditorBookieCheckTask}.
 */
public class AuditorBookieCheckTaskTest {

    private final ServerConfiguration conf = new ServerConfiguration();
    private AuditorStats auditorStats;
    private BookKeeperAdmin admin;
    private LedgerManager ledgerManager;
    private LedgerUnderreplicationManager underreplicationManager;
    private BookieLedgerIndexer ledgerIndexer;
    private AuditorBookieCheckTask bookieCheckTask;
    private final AtomicBoolean shutdownCompleted = new AtomicBoolean(false);
    private final AuditorTask.ShutdownTaskHandler shutdownTaskHandler = () -> shutdownCompleted.set(true);
    private long startLedgerId = 0;

    @Before
    public void setup() {
        TestStatsProvider statsProvider = new TestStatsProvider();
        TestStatsProvider.TestStatsLogger statsLogger = statsProvider.getStatsLogger(AUDITOR_SCOPE);
        final AuditorStats auditorStats = new AuditorStats(statsLogger);
        this.auditorStats = spy(auditorStats);
        admin = mock(BookKeeperAdmin.class);
        ledgerManager = mock(LedgerManager.class);
        underreplicationManager = mock(LedgerUnderreplicationManager.class);
        ledgerIndexer = mock(BookieLedgerIndexer.class);
        AuditorBookieCheckTask bookieCheckTask1 = new AuditorBookieCheckTask(
                conf, this.auditorStats, admin, ledgerManager, underreplicationManager,
                shutdownTaskHandler, ledgerIndexer, null, null);
        bookieCheckTask = spy(bookieCheckTask1);
    }

    @Test
    public void testShutdownAuditBookiesException()
            throws BKException, ReplicationException.BKAuditException, InterruptedException {
        doThrow(new ReplicationException.BKAuditException("test failed"))
                .when(bookieCheckTask)
                .auditBookies();
        bookieCheckTask.startAudit(true);

        assertTrue("shutdownTaskHandler should be execute.", shutdownCompleted.get());
    }

    @Test
    public void testAuditBookies()
            throws ReplicationException.UnavailableException, ReplicationException.BKAuditException, BKException {
        final String bookieId1 = "127.0.0.1:1000";
        final String bookieId2 = "127.0.0.1:1001";
        final long bookie1LedgersCount = 10;
        final long bookie2LedgersCount = 20;

        final Map<String, Set<Long>> bookiesAndLedgers = Maps.newHashMap();
        bookiesAndLedgers.put(bookieId1, getLedgers(bookie1LedgersCount));
        bookiesAndLedgers.put(bookieId2, getLedgers(bookie2LedgersCount));
        when(ledgerIndexer.getBookieToLedgerIndex()).thenReturn(bookiesAndLedgers);
        when(underreplicationManager.isLedgerReplicationEnabled()).thenReturn(true);

        CompletableFuture<Versioned<LedgerMetadata>> metaPromise = new CompletableFuture<>();
        final LongVersion version = mock(LongVersion.class);
        final LedgerMetadata metadata = mock(LedgerMetadata.class);
        metaPromise.complete(new Versioned<>(metadata, version));
        when(ledgerManager.readLedgerMetadata(anyLong())).thenReturn(metaPromise);

        CompletableFuture<Void> markPromise = new CompletableFuture<>();
        markPromise.complete(null);
        when(underreplicationManager.markLedgerUnderreplicatedAsync(anyLong(), anyCollection()))
                .thenReturn(markPromise);

        OpStatsLogger numUnderReplicatedLedgerStats = mock(OpStatsLogger.class);
        when(auditorStats.getNumUnderReplicatedLedger()).thenReturn(numUnderReplicatedLedgerStats);

        final List<BookieId> availableBookies = Lists.newArrayList();
        final List<BookieId> readOnlyBookies = Lists.newArrayList();
        // test bookie1 lost
        availableBookies.add(BookieId.parse(bookieId2));
        when(admin.getAvailableBookies()).thenReturn(availableBookies);
        when(admin.getReadOnlyBookies()).thenReturn(readOnlyBookies);
        bookieCheckTask.startAudit(true);
        verify(numUnderReplicatedLedgerStats, times(1))
                .registerSuccessfulValue(eq(bookie1LedgersCount));

        // test bookie2 lost
        numUnderReplicatedLedgerStats = mock(OpStatsLogger.class);
        when(auditorStats.getNumUnderReplicatedLedger()).thenReturn(numUnderReplicatedLedgerStats);
        availableBookies.clear();
        availableBookies.add(BookieId.parse(bookieId1));
        bookieCheckTask.startAudit(true);
        verify(numUnderReplicatedLedgerStats, times(1))
                .registerSuccessfulValue(eq(bookie2LedgersCount));

    }

    @Test
    public void testSingleReplicaLedgerIsNotMarkedUnderreplicated()
            throws ReplicationException.UnavailableException, ReplicationException.BKAuditException, BKException {
        long ledgerId = 1L;
        prepareFailedLedger(ledgerId);

        LedgerMetadata metadata = mock(LedgerMetadata.class);
        when(metadata.getEnsembleSize()).thenReturn(3);
        when(metadata.getWriteQuorumSize()).thenReturn(1);
        when(ledgerManager.readLedgerMetadata(ledgerId))
                .thenReturn(CompletableFuture.completedFuture(new Versioned<>(metadata, mock(LongVersion.class))));

        bookieCheckTask.startAudit(true);

        verify(underreplicationManager, never()).markLedgerUnderreplicatedAsync(anyLong(), anyCollection());
        assertEquals(1L, auditorStats.getNumSingleReplicaLedgersSkipped().get().longValue());
    }

    @Test
    public void testDeletedLedgerIsNotMarkedUnderreplicated()
            throws ReplicationException.UnavailableException, ReplicationException.BKAuditException, BKException {
        long ledgerId = 2L;
        prepareFailedLedger(ledgerId);

        CompletableFuture<Versioned<LedgerMetadata>> metadataFuture = new CompletableFuture<>();
        metadataFuture.completeExceptionally(new BKException.BKNoSuchLedgerExistsOnMetadataServerException());
        when(ledgerManager.readLedgerMetadata(ledgerId)).thenReturn(metadataFuture);

        bookieCheckTask.startAudit(true);

        verify(underreplicationManager, never()).markLedgerUnderreplicatedAsync(anyLong(), anyCollection());
    }

    @Test
    public void testMetadataReadFailureUsesFailOpenBehavior()
            throws ReplicationException.UnavailableException, ReplicationException.BKAuditException, BKException {
        long ledgerId = 3L;
        prepareFailedLedger(ledgerId);

        CompletableFuture<Versioned<LedgerMetadata>> metadataFuture = new CompletableFuture<>();
        metadataFuture.completeExceptionally(new BKException.BKMetadataSerializationException());
        when(ledgerManager.readLedgerMetadata(ledgerId)).thenReturn(metadataFuture);

        bookieCheckTask.startAudit(true);

        verify(underreplicationManager).markLedgerUnderreplicatedAsync(eq(ledgerId), anyCollection());
    }

    @Test
    public void testPendingMetadataReadTimesOutAndContinuesPublishing() throws Exception {
        long pendingLedgerId = 6L;
        long replicatedLedgerId = 7L;
        prepareFailedLedger(pendingLedgerId);
        conf.setZkTimeout(50);

        CompletableFuture<Versioned<LedgerMetadata>> pendingMetadata = new CompletableFuture<>();
        when(ledgerManager.readLedgerMetadata(pendingLedgerId)).thenReturn(pendingMetadata);
        LedgerMetadata replicatedMetadata = mock(LedgerMetadata.class);
        when(replicatedMetadata.getWriteQuorumSize()).thenReturn(2);
        when(replicatedMetadata.getLength()).thenReturn(4096L);
        when(ledgerManager.readLedgerMetadata(replicatedLedgerId)).thenReturn(
                CompletableFuture.completedFuture(new Versioned<>(replicatedMetadata, new LongVersion(0))));
        OpStatsLogger sizeStats = mock(OpStatsLogger.class);
        when(auditorStats.getUnderReplicatedLedgerTotalSize()).thenReturn(sizeStats);

        Set<Long> ledgerIds = new LinkedHashSet<>(Lists.newArrayList(pendingLedgerId, replicatedLedgerId));
        bookieCheckTask.publishSuspectedLedgersAsync(Lists.newArrayList("127.0.0.1:1000"), ledgerIds)
                .get(5, TimeUnit.SECONDS);

        assertFalse("The metadata read itself should not be completed by the timeout", pendingMetadata.isDone());
        verify(underreplicationManager).markLedgerUnderreplicatedAsync(eq(pendingLedgerId), anyCollection());
        verify(underreplicationManager).markLedgerUnderreplicatedAsync(eq(replicatedLedgerId), anyCollection());
        verify(sizeStats).registerSuccessfulValue(4096L);

        LedgerMetadata lateMetadata = mock(LedgerMetadata.class);
        when(lateMetadata.getWriteQuorumSize()).thenReturn(1);
        when(lateMetadata.getLength()).thenReturn(8192L);
        assertTrue(pendingMetadata.complete(new Versioned<>(lateMetadata, new LongVersion(0))));

        verify(underreplicationManager, times(2)).markLedgerUnderreplicatedAsync(anyLong(), anyCollection());
        assertEquals(0L, auditorStats.getNumSingleReplicaLedgersSkipped().get().longValue());
        verify(sizeStats, times(1)).registerSuccessfulValue(anyLong());
    }

    @Test
    public void testSingleReplicaSkipCounterCountsEventsAcrossFailedBookies()
            throws ReplicationException.UnavailableException, ReplicationException.BKAuditException, BKException {
        long ledgerId = 8L;
        prepareFailedLedger(ledgerId);
        Map<String, Set<Long>> bookiesAndLedgers = Maps.newHashMap();
        Set<Long> ledgerIds = Sets.newHashSet();
        ledgerIds.add(ledgerId);
        bookiesAndLedgers.put("127.0.0.1:1000", ledgerIds);
        bookiesAndLedgers.put("127.0.0.1:1001", ledgerIds);
        when(ledgerIndexer.getBookieToLedgerIndex()).thenReturn(bookiesAndLedgers);

        LedgerMetadata metadata = mock(LedgerMetadata.class);
        when(metadata.getEnsembleSize()).thenReturn(2);
        when(metadata.getWriteQuorumSize()).thenReturn(1);
        when(ledgerManager.readLedgerMetadata(ledgerId)).thenReturn(
                CompletableFuture.completedFuture(new Versioned<>(metadata, new LongVersion(0))));

        bookieCheckTask.startAudit(true);

        verify(underreplicationManager, never()).markLedgerUnderreplicatedAsync(anyLong(), anyCollection());
        assertEquals(2L, auditorStats.getNumSingleReplicaLedgersSkipped().get().longValue());
    }

    @Test
    public void testPublishedLedgerStatsExcludeSingleReplicaLedgers()
            throws ReplicationException.UnavailableException, ReplicationException.BKAuditException, BKException {
        long singleReplicaLedgerId = 4L;
        long replicatedLedgerId = 5L;
        String failedBookie = "127.0.0.1:1000";
        Map<String, Set<Long>> bookiesAndLedgers = Maps.newHashMap();
        Set<Long> ledgerIds = Sets.newHashSet();
        ledgerIds.add(singleReplicaLedgerId);
        ledgerIds.add(replicatedLedgerId);
        bookiesAndLedgers.put(failedBookie, ledgerIds);
        when(ledgerIndexer.getBookieToLedgerIndex()).thenReturn(bookiesAndLedgers);
        when(underreplicationManager.isLedgerReplicationEnabled()).thenReturn(true);
        when(underreplicationManager.markLedgerUnderreplicatedAsync(anyLong(), anyCollection()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(admin.getAvailableBookies()).thenReturn(Lists.newArrayList());
        when(admin.getReadOnlyBookies()).thenReturn(Lists.newArrayList());

        LedgerMetadata singleReplicaMetadata = mock(LedgerMetadata.class);
        when(singleReplicaMetadata.getWriteQuorumSize()).thenReturn(1);
        when(singleReplicaMetadata.getLength()).thenReturn(8192L);
        LedgerMetadata replicatedMetadata = mock(LedgerMetadata.class);
        when(replicatedMetadata.getWriteQuorumSize()).thenReturn(2);
        when(replicatedMetadata.getLength()).thenReturn(4096L);
        when(ledgerManager.readLedgerMetadata(singleReplicaLedgerId)).thenReturn(
                CompletableFuture.completedFuture(new Versioned<>(singleReplicaMetadata, mock(LongVersion.class))));
        when(ledgerManager.readLedgerMetadata(replicatedLedgerId)).thenReturn(
                CompletableFuture.completedFuture(new Versioned<>(replicatedMetadata, mock(LongVersion.class))));

        OpStatsLogger numUnderReplicatedLedgerStats = mock(OpStatsLogger.class);
        when(auditorStats.getNumUnderReplicatedLedger()).thenReturn(numUnderReplicatedLedgerStats);
        OpStatsLogger sizeStats = mock(OpStatsLogger.class);
        when(auditorStats.getUnderReplicatedLedgerTotalSize()).thenReturn(sizeStats);

        bookieCheckTask.startAudit(true);

        verify(numUnderReplicatedLedgerStats).registerSuccessfulValue(1L);
        verify(sizeStats).registerSuccessfulValue(4096L);
        verify(underreplicationManager, times(1)).markLedgerUnderreplicatedAsync(anyLong(), anyCollection());
    }

    private void prepareFailedLedger(long ledgerId)
            throws ReplicationException.UnavailableException, ReplicationException.BKAuditException, BKException {
        String failedBookie = "127.0.0.1:1000";
        Map<String, Set<Long>> bookiesAndLedgers = Maps.newHashMap();
        Set<Long> ledgerIds = Sets.newHashSet();
        ledgerIds.add(ledgerId);
        bookiesAndLedgers.put(failedBookie, ledgerIds);
        when(ledgerIndexer.getBookieToLedgerIndex()).thenReturn(bookiesAndLedgers);
        when(underreplicationManager.isLedgerReplicationEnabled()).thenReturn(true);
        when(underreplicationManager.markLedgerUnderreplicatedAsync(anyLong(), anyCollection()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(admin.getAvailableBookies()).thenReturn(Lists.newArrayList());
        when(admin.getReadOnlyBookies()).thenReturn(Lists.newArrayList());
    }

    private Set<Long> getLedgers(long count) {
        final Set<Long> ledgers = Sets.newHashSet();
        for (int i = 0; i < count; i++) {
            ledgers.add(i + startLedgerId++);
        }
        return ledgers;
    }
}
