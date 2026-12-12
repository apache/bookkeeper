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
package org.apache.bookkeeper.client;

import io.netty.util.HashedWheelTimer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadLocalRandom;
import lombok.CustomLog;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.feature.Feature;
import org.apache.bookkeeper.feature.FeatureProvider;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.net.BookieNode;
import org.apache.bookkeeper.net.DNSToSwitchMapping;
import org.apache.bookkeeper.net.NetworkTopology;
import org.apache.bookkeeper.net.NetworkTopologyImpl;
import org.apache.bookkeeper.net.Node;
import org.apache.bookkeeper.net.NodeBase;
import org.apache.bookkeeper.proto.BookieAddressResolver;
import org.apache.bookkeeper.stats.StatsLogger;
import org.apache.bookkeeper.util.BookKeeperConstants;
import org.apache.commons.lang3.tuple.Pair;

/**
 * A placement policy use region information in the network topology for placing ensembles.
 *
 * @see EnsemblePlacementPolicy
 */
@CustomLog
public class RegionAwareEnsemblePlacementPolicy extends RackawareEnsemblePlacementPolicy {

    public static final String REPP_REGIONS_TO_WRITE = "reppRegionsToWrite";
    public static final String REPP_MINIMUM_REGIONS_FOR_DURABILITY = "reppMinimumRegionsForDurability";
    public static final String REPP_ENABLE_DURABILITY_ENFORCEMENT_IN_REPLACE =
        "reppEnableDurabilityEnforcementInReplace";
    public static final String REPP_DISABLE_DURABILITY_FEATURE_NAME = "reppDisableDurabilityFeatureName";
    public static final String REPP_DISALLOW_BOOKIE_PLACEMENT_IN_REGION_FEATURE_NAME =
        "reppDisallowBookiePlacementInRegionFeatureName";
    public static final String REPP_DISABLE_DURABILITY_ENFORCEMENT_FEATURE = "reppDisableDurabilityEnforcementFeature";
    public static final String REPP_ENABLE_VALIDATION = "reppEnableValidation";
    public static final String REGION_AWARE_ANOMALOUS_ENSEMBLE = "region_aware_anomalous_ensemble";
    static final int MINIMUM_REGIONS_FOR_DURABILITY_DEFAULT = 2;
    static final int REGIONID_DISTANCE_FROM_LEAVES = 2;
    static final String UNKNOWN_REGION = "UnknownRegion";
    static final int REMOTE_NODE_IN_REORDER_SEQUENCE = 2;

    protected final Map<String, TopologyAwareEnsemblePlacementPolicy> perRegionPlacement;
    protected final ConcurrentMap<BookieId, String> address2Region;
    /**
     * Region of the read-only bookies. A bookie that turns read-only leaves the writable set, so its entry is removed
     * from {@link #address2Region} (see {@link #handleBookiesThatLeft(Set)}), but it still holds ledger data in its
     * region and the adherence check must keep using that region. Only used by the adherence check, never for
     * placement, and pruned to the current read-only set on every cluster change.
     */
    private final ConcurrentMap<BookieId, String> readOnlyBookie2Region = new ConcurrentHashMap<>();
    protected FeatureProvider featureProvider;
    protected String disallowBookiePlacementInRegionFeatureName;
    protected String myRegion = null;
    protected int minRegionsForDurability = 0;
    protected boolean enableValidation = true;
    protected boolean enforceDurabilityInReplace = false;
    protected Feature disableDurabilityFeature;
    private int lastRegionIndex = 0;

    RegionAwareEnsemblePlacementPolicy() {
        super();
        perRegionPlacement = new HashMap<String, TopologyAwareEnsemblePlacementPolicy>();
        address2Region = new ConcurrentHashMap<BookieId, String>();
    }

    protected String getLocalRegion(BookieNode node) {
        if (null == node || null == node.getAddr()) {
            return UNKNOWN_REGION;
        }
        return getRegion(node.getAddr());
    }

    protected String getRegion(BookieId addr) {
        String region = address2Region.get(addr);
        if (null == region) {
            region = parseBookieRegion(addr);
            address2Region.putIfAbsent(addr, region);
        }
        return region;
    }

    protected String parseBookieRegion(BookieId addr) {
        String networkLocation = resolveNetworkLocation(addr);
        if (NetworkTopology.DEFAULT_REGION_AND_RACK.equals(networkLocation)) {
            return UNKNOWN_REGION;
        } else {
            String[] parts = networkLocation.split(NodeBase.PATH_SEPARATOR_STR);
            if (parts.length <= 1) {
                return UNKNOWN_REGION;
            } else {
                return parts[1];
            }
        }
    }

    @Override
    public Set<BookieId> onClusterChanged(Set<BookieId> writableBookies, Set<BookieId> readOnlyBookies) {
        // Record the region of the read-only bookies first: bookies that just left the writable set are evicted from
        // address2Region by the super call below. Resolving here, once per bookie, keeps the per-ledger adherence
        // check free of any topology resolution.
        for (BookieId readOnlyBookie : readOnlyBookies) {
            if (writableBookies.contains(readOnlyBookie) || readOnlyBookie2Region.containsKey(readOnlyBookie)) {
                continue;
            }
            String region = address2Region.get(readOnlyBookie);
            readOnlyBookie2Region.put(readOnlyBookie, region != null ? region : parseBookieRegion(readOnlyBookie));
        }
        Set<BookieId> deadBookies = super.onClusterChanged(writableBookies, readOnlyBookies);
        readOnlyBookie2Region.keySet().retainAll(readOnlyBookies);
        return deadBookies;
    }

    @Override
    public void handleBookiesThatLeft(Set<BookieId> leftBookies) {
        // case 1: (In some situation, eg, Broker and bookie restart concurrently.)
        //1. Bookie X join cluster for the first time, encounters a region exception, and `address2Region` record X's
        // region as default-region.
        //2. Bookie X left cluster and is removed from knownBookies, but address2Region retains the information of
        // bookie X.
        //3. update Bookie X's rack info, and calling `onBookieRackChange` will only update address2Region for
        // addresses present in knownBookies; therefore, bookie X's region info is not updated.
        //4. Bookie X join cluster again, since address2Region contains the previous default-region information,
        // getRegion will directly use cached data, resulting of an incorrect region.

        // The bookie region is initialized to "default-region" in address2Region.
        // We should ensure that when a bookie leaves the cluster,
        // we also clean up the corresponding region information for that bookie in address2Region,
        // so that it can update the correct region for the bookie during onBookieRackChange and
        // handleBookiesThatJoined.
        // to avoid traffic skew in ensemble selection.
        leftBookies.forEach(address2Region::remove);
        super.handleBookiesThatLeft(leftBookies);

        for (TopologyAwareEnsemblePlacementPolicy policy: perRegionPlacement.values()) {
            policy.handleBookiesThatLeft(leftBookies);
        }
    }

    @Override
    public void handleBookiesThatJoined(Set<BookieId> joinedBookies) {
        Map<String, Set<BookieId>> perRegionClusterChange = new HashMap<String, Set<BookieId>>();

        // node joined
        for (BookieId addr : joinedBookies) {
            BookieNode node = createBookieNode(addr);
            topology.add(node);
            knownBookies.put(addr, node);
            historyBookies.put(addr, node);
            String region = getLocalRegion(node);
            if (null == perRegionPlacement.get(region)) {
                perRegionPlacement.put(region, new RackawareEnsemblePlacementPolicy()
                        .initialize(dnsResolver, timer, this.reorderReadsRandom, this.stabilizePeriodSeconds,
                                this.reorderThresholdPendingRequests, this.isWeighted, this.maxWeightMultiple,
                                this.minNumRacksPerWriteQuorum, this.enforceMinNumRacksPerWriteQuorum,
                                this.ignoreLocalNodeInPlacementPolicy,
                                this.useHostnameResolveLocalNodePlacementPolicy, statsLogger, bookieAddressResolver)
                        .withDefaultRack(NetworkTopology.DEFAULT_REGION_AND_RACK));
            }

            Set<BookieId> regionSet = perRegionClusterChange.get(region);
            if (null == regionSet) {
                regionSet = new HashSet<BookieId>();
                regionSet.add(addr);
                perRegionClusterChange.put(region, regionSet);
            } else {
                regionSet.add(addr);
            }


            log.debug().attr("bookieAddr", addr).log("Cluster changed. New bookie joined the cluster.");

        }

        for (Map.Entry<String, TopologyAwareEnsemblePlacementPolicy> regionEntry : perRegionPlacement.entrySet()) {
            Set<BookieId> regionSet = perRegionClusterChange.get(regionEntry.getKey());
            if (null == regionSet) {
                regionSet = new HashSet<BookieId>();
            }
            regionEntry.getValue().handleBookiesThatJoined(regionSet);
        }
    }

    @Override
    public void onBookieRackChange(List<BookieId> bookieAddressList) {
        rwLock.writeLock().lock();
        try {
            bookieAddressList.forEach(bookieAddress -> {
                try {
                    BookieNode node = knownBookies.get(bookieAddress);
                    if (node != null) {
                        // refresh the rack info if its a known bookie
                        BookieNode newNode = createBookieNode(bookieAddress);
                        if (!newNode.getNetworkLocation().equals(node.getNetworkLocation())) {
                            topology.remove(node);
                            topology.add(newNode);
                            knownBookies.put(bookieAddress, newNode);
                            historyBookies.put(bookieAddress, newNode);
                        }
                        //Handle per region placement policy.
                        String oldRegion = getRegion(bookieAddress);
                        String newRegion = parseBookieRegion(newNode.getAddr());
                        if (oldRegion.equals(newRegion)) {
                            TopologyAwareEnsemblePlacementPolicy regionPlacement = perRegionPlacement.get(oldRegion);
                            regionPlacement.onBookieRackChange(Collections.singletonList(bookieAddress));
                        } else {
                            address2Region.put(bookieAddress, newRegion);
                            TopologyAwareEnsemblePlacementPolicy oldRegionPlacement = perRegionPlacement.get(oldRegion);
                            oldRegionPlacement.handleBookiesThatLeft(Collections.singleton(bookieAddress));
                            TopologyAwareEnsemblePlacementPolicy newRegionPlacement = perRegionPlacement.get(
                                    newRegion);
                            if (newRegionPlacement == null) {
                                newRegionPlacement = new RackawareEnsemblePlacementPolicy()
                                        .initialize(dnsResolver, timer, this.reorderReadsRandom,
                                                this.stabilizePeriodSeconds, this.reorderThresholdPendingRequests,
                                                this.isWeighted, this.maxWeightMultiple,
                                                this.minNumRacksPerWriteQuorum, this.enforceMinNumRacksPerWriteQuorum,
                                                this.ignoreLocalNodeInPlacementPolicy,
                                                this.useHostnameResolveLocalNodePlacementPolicy, statsLogger,
                                                bookieAddressResolver)
                                        .withDefaultRack(NetworkTopology.DEFAULT_REGION_AND_RACK);
                                perRegionPlacement.put(newRegion, newRegionPlacement);
                            }
                            newRegionPlacement.handleBookiesThatJoined(Collections.singleton(bookieAddress));
                        }
                    } else if (readOnlyBookie2Region.containsKey(bookieAddress)) {
                        // A read-only bookie is not a known bookie, but the adherence check relies on its region:
                        // refresh it here, on the notification path, so the audit never has to resolve it.
                        readOnlyBookie2Region.put(bookieAddress, parseBookieRegion(bookieAddress));
                    }
                } catch (IllegalArgumentException | NetworkTopologyImpl.InvalidTopologyException e) {
                    log.error()
                            .exception(e)
                            .attr("bookieAddress", bookieAddress)
                            .log("Failed to update bookie rack info");
                }
            });
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    @Override
    public RegionAwareEnsemblePlacementPolicy initialize(ClientConfiguration conf,
                                                         Optional<DNSToSwitchMapping> optionalDnsResolver,
                                                         HashedWheelTimer timer,
                                                         FeatureProvider featureProvider,
                                                         StatsLogger statsLogger,
                                                         BookieAddressResolver bookieAddressResolver) {
        super.initialize(conf, optionalDnsResolver, timer, featureProvider, statsLogger, bookieAddressResolver)
                .withDefaultRack(NetworkTopology.DEFAULT_REGION_AND_RACK);
        myRegion = getLocalRegion(localNode);
        enableValidation = conf.getBoolean(REPP_ENABLE_VALIDATION, true);
        // We have to statically provide regions we want the writes to go through and how many regions
        // are required for durability. This decision cannot be driven by the active bookies as the
        // current topology will not be indicative of constraints that must be enforced for durability
        String regionsString = conf.getString(REPP_REGIONS_TO_WRITE, null);
        if (null != regionsString) {
            // Regions are specified as
            // R1;R2;...
            String[] regions = regionsString.split(";");
            for (String region : regions) {
                perRegionPlacement.put(region, new RackawareEnsemblePlacementPolicy(true)
                        .initialize(dnsResolver, timer, this.reorderReadsRandom, this.stabilizePeriodSeconds,
                                this.reorderThresholdPendingRequests, this.isWeighted, this.maxWeightMultiple,
                                this.minNumRacksPerWriteQuorum, this.enforceMinNumRacksPerWriteQuorum,
                                this.ignoreLocalNodeInPlacementPolicy, this.useHostnameResolveLocalNodePlacementPolicy,
                                statsLogger, bookieAddressResolver)
                        .withDefaultRack(NetworkTopology.DEFAULT_REGION_AND_RACK));
            }
            minRegionsForDurability = conf.getInt(REPP_MINIMUM_REGIONS_FOR_DURABILITY,
                    MINIMUM_REGIONS_FOR_DURABILITY_DEFAULT);
            if (minRegionsForDurability > 0) {
                enforceDurability = true;
                enforceDurabilityInReplace = conf.getBoolean(REPP_ENABLE_DURABILITY_ENFORCEMENT_IN_REPLACE, true);
            }
            if (regions.length < minRegionsForDurability) {
                throw new IllegalArgumentException(
                        "Regions provided are insufficient to meet the durability constraints");
            }
        }
        this.featureProvider = featureProvider;
        this.disallowBookiePlacementInRegionFeatureName =
            conf.getString(REPP_DISALLOW_BOOKIE_PLACEMENT_IN_REGION_FEATURE_NAME);
        this.disableDurabilityFeature = conf.getFeature(REPP_DISABLE_DURABILITY_ENFORCEMENT_FEATURE, null);
        if (null == disableDurabilityFeature) {
            this.disableDurabilityFeature =
                    featureProvider.getFeature(
                        conf.getString(REPP_DISABLE_DURABILITY_FEATURE_NAME,
                                BookKeeperConstants.FEATURE_REPP_DISABLE_DURABILITY_ENFORCEMENT));
        }
        return this;
    }

    protected List<BookieNode> selectRandomFromRegions(Set<String> availableRegions,
                                            int numBookies,
                                            Set<Node> excludeBookies,
                                            Predicate<BookieNode> predicate,
                                            Ensemble<BookieNode> ensemble)
        throws BKException.BKNotEnoughBookiesException {
        List<BookieNode> availableBookies = new ArrayList<BookieNode>();
        for (BookieNode bookieNode: knownBookies.values()) {
            if (availableRegions.contains(getLocalRegion(bookieNode))) {
                availableBookies.add(bookieNode);
            }
        }

        return selectRandomInternal(availableBookies,  numBookies, excludeBookies, predicate, ensemble);
    }


    @Override
    public PlacementResult<List<BookieId>> newEnsemble(int ensembleSize, int writeQuorumSize,
            int ackQuorumSize, Map<String, byte[]> customMetadata, Set<BookieId> excludedBookies)
            throws BKException.BKNotEnoughBookiesException {

        int effectiveMinRegionsForDurability = disableDurabilityFeature.isAvailable() ? 1 : minRegionsForDurability;

        // All of these conditions indicate bad configuration
        if (ackQuorumSize < effectiveMinRegionsForDurability) {
            throw new IllegalArgumentException(
                    "Ack Quorum size provided are insufficient to meet the durability constraints");
        } else if (ensembleSize < writeQuorumSize) {
            throw new IllegalArgumentException(
                    "write quorum (" + writeQuorumSize + ") cannot exceed ensemble size (" + ensembleSize + ")");
        } else if (writeQuorumSize < ackQuorumSize) {
            throw new IllegalArgumentException(
                    "ack quorum (" + ackQuorumSize + ") cannot exceed write quorum size (" + writeQuorumSize + ")");
        } else if (effectiveMinRegionsForDurability > 0) {
            // We must survive the failure of numRegions - effectiveMinRegionsForDurability. When these
            // regions have failed we would spread the replicas over the remaining
            // effectiveMinRegionsForDurability regions; we have to make sure that the ack quorum is large
            // enough such that there is a configuration for spreading the replicas across
            // effectiveMinRegionsForDurability - 1 regions
            if (ackQuorumSize <= (writeQuorumSize - (writeQuorumSize / effectiveMinRegionsForDurability))) {
                throw new IllegalArgumentException("ack quorum (" + ackQuorumSize + ") "
                    + "violates the requirement to satisfy durability constraints when running in degraded mode");
            }
        }

        rwLock.readLock().lock();
        try {
            Set<BookieId> comprehensiveExclusionBookiesSet = addDefaultRackBookiesIfMinNumRacksIsEnforced(
                    excludedBookies);
            Set<Node> excludeNodes = convertBookiesToNodes(comprehensiveExclusionBookiesSet);
            List<String> availableRegions = new ArrayList<>();
            for (Map.Entry<String, TopologyAwareEnsemblePlacementPolicy> entry : perRegionPlacement.entrySet()) {
                String region = entry.getKey();
                if (!entry.getValue().knownBookies.isEmpty() && (null == disallowBookiePlacementInRegionFeatureName
                        || !featureProvider.scope(region).getFeature(disallowBookiePlacementInRegionFeatureName)
                            .isAvailable())) {
                    availableRegions.add(region);
                }
            }
            int numRegionsAvailable = availableRegions.size();

            // If we were unable to get region information or all regions are disallowed which is
            // an invalid configuration; default to random selection from the set of nodes
            if (numRegionsAvailable < 1) {
                // We cant disallow all regions; if we did, raise an alert to draw attention
                if (perRegionPlacement.keySet().size() >= 1) {
                    log.error("No regions available, invalid configuration");
                }
                List<BookieNode> bns = selectRandom(ensembleSize, excludeNodes, TruePredicate.INSTANCE,
                    EnsembleForReplacementWithNoConstraints.INSTANCE);
                ArrayList<BookieId> addrs = new ArrayList<BookieId>(ensembleSize);
                for (BookieNode bn : bns) {
                    addrs.add(bn.getAddr());
                }
                return PlacementResult.of(addrs,
                                          isEnsembleAdheringToPlacementPolicy(
                                                  addrs, writeQuorumSize, ackQuorumSize));
            }

            // Single region, fall back to RackAwareEnsemblePlacement
            if (numRegionsAvailable < 2) {
                RRTopologyAwareCoverageEnsemble ensemble = new RRTopologyAwareCoverageEnsemble(ensembleSize,
                        writeQuorumSize, ackQuorumSize, REGIONID_DISTANCE_FROM_LEAVES,
                        effectiveMinRegionsForDurability > 0 ? new HashSet<>(perRegionPlacement.keySet()) : null,
                        effectiveMinRegionsForDurability, minNumRacksPerWriteQuorum);
                TopologyAwareEnsemblePlacementPolicy nextPolicy = perRegionPlacement.get(
                        availableRegions.iterator().next());
                PlacementResult<List<BookieId>> placementResult = nextPolicy.newEnsemble(ensembleSize,
                        writeQuorumSize, writeQuorumSize, comprehensiveExclusionBookiesSet, ensemble, ensemble);
                return PlacementResult.of(placementResult.getResult(),
                        isEnsembleAdheringToPlacementPolicy(
                                placementResult.getResult(), writeQuorumSize, ackQuorumSize));
            }

            int remainingEnsemble = ensembleSize;
            int remainingWriteQuorum = writeQuorumSize;

            // Equally distribute the nodes across all regions to whatever extent possible
            // with the hierarchy in mind
            // Try and place as many nodes in a region as possible, the ones that cannot be
            // accommodated are placed on other regions
            // Within each region try and follow rack aware placement
            Map<String, Pair<Integer, Integer>> regionsWiseAllocation = new HashMap<>();
            for (String region: availableRegions) {
                regionsWiseAllocation.put(region, Pair.of(0, 0));
            }
            int remainingEnsembleBeforeIteration;
            int numRemainingRegions;
            Set<String> regionsReachedMaxAllocation = new HashSet<String>();
            RRTopologyAwareCoverageEnsemble ensemble;
            do {
                numRemainingRegions = numRegionsAvailable - regionsReachedMaxAllocation.size();
                ensemble = new RRTopologyAwareCoverageEnsemble(ensembleSize, writeQuorumSize, ackQuorumSize,
                        REGIONID_DISTANCE_FROM_LEAVES,
                        // We pass all regions we know off to the coverage ensemble as
                        // regardless of regions that are available; constraints are
                        // always applied based on all possible regions
                        effectiveMinRegionsForDurability > 0 ? new HashSet<>(perRegionPlacement.keySet()) : null,
                        effectiveMinRegionsForDurability, minNumRacksPerWriteQuorum);
                remainingEnsembleBeforeIteration = remainingEnsemble;
                int regionsToAllocate = numRemainingRegions;
                int startRegionIndex = lastRegionIndex % numRegionsAvailable;
                int localRegionIndex = -1;
                if (myRegion != null && !UNKNOWN_REGION.equals(myRegion)) {
                    localRegionIndex = availableRegions.indexOf(myRegion);
                }
                String region = myRegion;
                for (int i = 0; i < numRegionsAvailable; ++i) {
                    // select the local region first, and for the rest region select, use round-robin selection.
                    if (i > 0 || localRegionIndex == -1) {
                        if (startRegionIndex % numRegionsAvailable == localRegionIndex) {
                            startRegionIndex++;
                        }
                        region = availableRegions.get(startRegionIndex % numRegionsAvailable);
                        startRegionIndex++;
                    }
                    final Pair<Integer, Integer> currentAllocation = regionsWiseAllocation.get(region);
                    TopologyAwareEnsemblePlacementPolicy policyWithinRegion = perRegionPlacement.get(region);
                    if (!regionsReachedMaxAllocation.contains(region)) {
                        if (numRemainingRegions <= 0) {
                            log.error("Inconsistent State: This should never happen");
                            throw new BKException.BKNotEnoughBookiesException();
                        }
                        // try to place the bookies as balance as possible across all the regions
                        int addToEnsembleSize = Math.min(remainingEnsemble, remainingEnsemble / regionsToAllocate
                                + (remainingEnsemble % regionsToAllocate == 0 ? 0 : 1));
                        boolean success = false;
                        while (addToEnsembleSize > 0) {
                            int addToWriteQuorum = Math.max(1, Math.min(remainingWriteQuorum,
                                        Math.round(1.0f * writeQuorumSize * addToEnsembleSize / ensembleSize)));
                            // Temp ensemble will be merged back into the ensemble only if we are able to successfully
                            // allocate the target number of bookies in this region; if we fail because we dont have
                            // enough bookies; then we retry the process with a smaller target
                            RRTopologyAwareCoverageEnsemble tempEnsemble =
                                new RRTopologyAwareCoverageEnsemble(ensemble);
                            int newEnsembleSize = currentAllocation.getLeft() + addToEnsembleSize;
                            int newWriteQuorumSize = currentAllocation.getRight() + addToWriteQuorum;
                            try {
                                List<BookieId> allocated = policyWithinRegion
                                        .newEnsemble(newEnsembleSize, newWriteQuorumSize, newWriteQuorumSize,
                                                comprehensiveExclusionBookiesSet, tempEnsemble, tempEnsemble)
                                        .getResult();
                                ensemble = tempEnsemble;
                                remainingEnsemble -= addToEnsembleSize;
                                remainingWriteQuorum -= addToWriteQuorum;
                                regionsWiseAllocation.put(region, Pair.of(newEnsembleSize, newWriteQuorumSize));
                                success = true;
                                regionsToAllocate--;
                                lastRegionIndex = startRegionIndex;
                                log.info()
                                        .attr("region", region)
                                        .attr("ensembleSize", newEnsembleSize)
                                        .attr("writeQuorumSize", newWriteQuorumSize)
                                        .attr("allocated", allocated)
                                        .log("Region allocating bookies");
                                break;
                            } catch (BKException.BKNotEnoughBookiesException exc) {
                                log.warn()
                                        .attr("ensembleSize", newEnsembleSize)
                                        .attr("region", region)
                                        .attr("suggestedEnsembleSize", (newEnsembleSize - 1))
                                        .log("Could not allocate bookies in region, try allocating bookies");
                                addToEnsembleSize--;
                            }
                        }

                        // we couldn't allocate additional bookies from the region,
                        // it should have reached its max allocation.
                        if (!success) {
                            regionsReachedMaxAllocation.add(region);
                        }
                    }

                    if (regionsReachedMaxAllocation.contains(region)) {
                        if (currentAllocation.getLeft() > 0) {
                            log.info()
                                    .attr("bookieCount", currentAllocation.getLeft())
                                    .attr("region", region)
                                    .attr("comprehensiveExclusionBookiesSet", comprehensiveExclusionBookiesSet)
                                    .attr("ensemble", ensemble)
                                    .log("Allocating bookies");
                            policyWithinRegion.newEnsemble(
                                    currentAllocation.getLeft(),
                                    currentAllocation.getRight(),
                                    currentAllocation.getRight(),
                                    comprehensiveExclusionBookiesSet,
                                    ensemble,
                                    ensemble);
                            log.info()
                                    .attr("bookiesCount", currentAllocation.getLeft())
                                    .attr("region", region)
                                    .attr("ensemble", ensemble)
                                    .log("Allocated bookies");
                        }
                    }
                }

                if (regionsReachedMaxAllocation.containsAll(regionsWiseAllocation.keySet())) {
                    break;
                }
            } while ((remainingEnsemble > 0) && (remainingEnsemble < remainingEnsembleBeforeIteration));

            List<BookieId> bookieList = ensemble.toList();
            if (ensembleSize != bookieList.size()) {
                log.error()
                        .attr("ensembleSize", ensembleSize)
                        .attr("bookieList", bookieList)
                        .log("Not enough bookies are available to form an ensemble");
                throw new BKException.BKNotEnoughBookiesException();
            }

            if (enableValidation && !ensemble.validate()) {
                log.error()
                        .attr("ensembleSize", ensembleSize)
                        .attr("bookieList", bookieList)
                        .log("Not enough bookies are available to form a valid ensemble");
                throw new BKException.BKNotEnoughBookiesException();
            }
            log.info().attr("ensemble", ensemble).log("Bookies allocated successfully");
            List<BookieId> ensembleList = ensemble.toList();
            return PlacementResult.of(ensembleList,
                    isEnsembleAdheringToPlacementPolicy(ensembleList, writeQuorumSize, ackQuorumSize));
        } finally {
            rwLock.readLock().unlock();
        }
    }

    @Override
    public PlacementResult<BookieId> replaceBookie(int ensembleSize, int writeQuorumSize, int ackQuorumSize,
            Map<String, byte[]> customMetadata, List<BookieId> currentEnsemble,
            BookieId bookieToReplace, Set<BookieId> excludeBookies)
            throws BKException.BKNotEnoughBookiesException {
        rwLock.readLock().lock();
        try {
            boolean enforceDurability = enforceDurabilityInReplace && !disableDurabilityFeature.isAvailable();
            int effectiveMinRegionsForDurability = enforceDurability ? minRegionsForDurability : 1;
            Set<BookieId> comprehensiveExclusionBookiesSet = addDefaultRackBookiesIfMinNumRacksIsEnforced(
                    excludeBookies);
            Set<Node> excludeNodes = convertBookiesToNodes(comprehensiveExclusionBookiesSet);
            RRTopologyAwareCoverageEnsemble ensemble = new RRTopologyAwareCoverageEnsemble(ensembleSize,
                writeQuorumSize,
                ackQuorumSize,
                REGIONID_DISTANCE_FROM_LEAVES,
                effectiveMinRegionsForDurability > 0 ? new HashSet<String>(perRegionPlacement.keySet()) : null,
                effectiveMinRegionsForDurability, minNumRacksPerWriteQuorum);

            BookieNode bookieNodeToReplace = knownBookies.get(bookieToReplace);
            if (null == bookieNodeToReplace) {
                bookieNodeToReplace = createBookieNode(bookieToReplace);
            }
            excludeNodes.add(bookieNodeToReplace);

            for (BookieId bookieAddress: currentEnsemble) {
                if (bookieAddress.equals(bookieToReplace)) {
                    continue;
                }

                BookieNode bn = knownBookies.get(bookieAddress);
                if (null == bn) {
                    bn = createBookieNode(bookieAddress);
                }

                excludeNodes.add(bn);

                if (!ensemble.apply(bn, ensemble)) {
                    log.warn("Anomalous ensemble detected");
                    if (null != statsLogger) {
                        statsLogger.getCounter(REGION_AWARE_ANOMALOUS_ENSEMBLE).inc();
                    }
                    enforceDurability = false;
                }

                ensemble.addNode(bn);
            }


            log.debug()
            .attr("bookieToReplace", bookieToReplace)
            .attr("excludeNodes", excludeNodes)
            .log("Trying to choose a new bookie to replace existing one");

            // pick a candidate from same rack to replace
            BookieNode candidate = replaceFromRack(bookieNodeToReplace, excludeNodes,
                ensemble, ensemble, enforceDurability);

            log.debug()
            .attr("candidate", candidate)
            .attr("bookieNodeToReplace", bookieNodeToReplace)
            .log("Bookie chosen to replace existing bookie");

            BookieId candidateAddr = candidate.getAddr();
            List<BookieId> newEnsemble = new ArrayList<BookieId>(currentEnsemble);
            if (currentEnsemble.isEmpty()) {
                /*
                 * in testing code there are test cases which would pass empty
                 * currentEnsemble
                 */
                newEnsemble.add(candidateAddr);
            } else {
                newEnsemble.set(currentEnsemble.indexOf(bookieToReplace), candidateAddr);
            }
            return PlacementResult.of(candidateAddr,
                    isEnsembleAdheringToPlacementPolicy(newEnsemble, writeQuorumSize, ackQuorumSize));
        } finally {
            rwLock.readLock().unlock();
        }
    }

    protected BookieNode replaceFromRack(BookieNode bookieNodeToReplace,
                                         Set<Node> excludeBookies,
                                         Predicate<BookieNode> predicate,
                                         Ensemble<BookieNode> ensemble,
                                         boolean enforceDurability)
        throws BKException.BKNotEnoughBookiesException {
        Set<String> availableRegions = new HashSet<String>();
        for (String region: perRegionPlacement.keySet()) {
            if ((null == disallowBookiePlacementInRegionFeatureName)
                    || !featureProvider.scope(region).getFeature(disallowBookiePlacementInRegionFeatureName)
                        .isAvailable()) {
                availableRegions.add(region);
            }
        }
        String regionForBookieToReplace = getLocalRegion(bookieNodeToReplace);
        if (availableRegions.contains(regionForBookieToReplace)) {
            TopologyAwareEnsemblePlacementPolicy regionPolicy = perRegionPlacement.get(regionForBookieToReplace);
            if (null != regionPolicy) {
                try {
                    // select one from local rack => it falls back to selecting a node from the region
                    // if the rack does not have an available node, selecting from the same region
                    // should not violate durability constraints so we can simply not have to check
                    // for that.
                    return regionPolicy.selectFromNetworkLocation(
                        bookieNodeToReplace.getNetworkLocation(),
                        excludeBookies,
                        TruePredicate.INSTANCE,
                        EnsembleForReplacementWithNoConstraints.INSTANCE,
                        true);
                } catch (BKException.BKNotEnoughBookiesException e) {
                    log.warn()
                            .attr("getNetworkLocation", bookieNodeToReplace.getNetworkLocation())
                            .attr("excludeBookies", excludeBookies)
                            .log("Failed to choose a bookie, fallback to choose bookie randomly from the cluster");
                }
            }
        }

        // randomly choose one from all the regions that are available, ignore the provided predicate if we are not
        // enforcing durability.
        return selectRandomFromRegions(availableRegions, 1,
            excludeBookies,
            enforceDurability ? predicate : TruePredicate.INSTANCE,
            enforceDurability ? ensemble : EnsembleForReplacementWithNoConstraints.INSTANCE).get(0);
    }

    @Override
    public final DistributionSchedule.WriteSet reorderReadSequence(
            List<BookieId> ensemble,
            BookiesHealthInfo bookiesHealthInfo,
            DistributionSchedule.WriteSet writeSet) {
        if (UNKNOWN_REGION.equals(myRegion)) {
            return super.reorderReadSequence(ensemble, bookiesHealthInfo, writeSet);
        } else {
            Map<Integer, String> writeSetWithRegion = new HashMap<>();
            for (int i = 0; i < writeSet.size(); i++) {
                int idx = writeSet.get(i);
                writeSetWithRegion.put(idx, getRegion(ensemble.get(idx)));
            }
            return super.reorderReadSequenceWithRegion(ensemble, writeSet, writeSetWithRegion,
                bookiesHealthInfo, true, myRegion, REMOTE_NODE_IN_REORDER_SEQUENCE);
        }
    }

    @Override
    public final DistributionSchedule.WriteSet reorderReadLACSequence(
            List<BookieId> ensemble,
            BookiesHealthInfo bookiesHealthInfo,
            DistributionSchedule.WriteSet writeSet) {
        if (UNKNOWN_REGION.equals(myRegion)) {
            return super.reorderReadLACSequence(ensemble, bookiesHealthInfo, writeSet);
        }
        DistributionSchedule.WriteSet finalList = reorderReadSequence(ensemble, bookiesHealthInfo, writeSet);
        finalList.addMissingIndices(ensemble.size());
        return finalList;
    }

    /**
     * Region of a bookie that is not writable (down, read-only or decommissioned), read from in-memory state only:
     * the read-only bookies' regions, then the {@code address2Region} cache. The read-only map comes first because
     * it is refreshed when the mapping of a read-only bookie changes, while {@code address2Region} may have been
     * filled earlier by a read ({@link #reorderReadSequence}) and not be updated for a bookie that is not known.
     * It never resolves the network location: that can block on DNS or a topology script, and the adherence check
     * runs under the placement read lock, possibly on a metadata callback thread. A bookie that is in neither is
     * reported as {@link #UNKNOWN_REGION}.
     */
    private String getCachedRegionOrUnknown(BookieId addr) {
        String region = readOnlyBookie2Region.get(addr);
        if (region == null) {
            region = address2Region.get(addr);
        }
        return region != null ? region : UNKNOWN_REGION;
    }

    private boolean isPlacementAllowedInRegion(String region) {
        return null == disallowBookiePlacementInRegionFeatureName
                || !featureProvider.scope(region).getFeature(disallowBookiePlacementInRegionFeatureName).isAvailable();
    }

    /**
     * Checks whether the ensemble adheres to the placement policy, for every write quorum of the ensemble:
     * <ul>
     * <li>{@code FAIL}: the quorum has no known bookie, or contains a bookie on the default rack while
     * {@code enforceMinNumRacksPerWriteQuorum} is set, or violates the durability constraints (when enabled), or
     * the bookies sharing a region don't satisfy the rack aware policy within that region.</li>
     * <li>{@code MEETS_SOFT}: the quorum covers fewer regions than {@code writeQuorumSize}, or the region of one of
     * its bookies is unresolved, but the bookies of each region satisfy the rack aware policy within the region.</li>
     * <li>{@code MEETS_STRICT}: every bookie of every quorum is in a different, resolved region.</li>
     * </ul>
     * A bookie whose region is unresolved ({@link #UNKNOWN_REGION}) is never evidence of an independent region: it
     * does not count towards the regions required for durability, and for the durability check it is assumed to be in
     * the worst possible region. Bookies that are not writable (e.g. down or read-only) are ignored by the rack
     * analysis; their region is only taken from in-memory state, never resolved.
     */
    @Override
    public PlacementPolicyAdherence isEnsembleAdheringToPlacementPolicy(List<BookieId> ensembleList,
            int writeQuorumSize, int ackQuorumSize) {
        if (ensembleList == null || ensembleList.isEmpty()) {
            return PlacementPolicyAdherence.FAIL;
        }
        // knownBookies (and the per region policies' bookies) are guarded by rwLock; callers such as the Auditor do
        // not hold the lock. It is reentrant, so callers that already hold it (newEnsemble, ...) are fine.
        rwLock.readLock().lock();
        try {
            return checkPlacementPolicyAdherence(ensembleList, writeQuorumSize, ackQuorumSize);
        } catch (RuntimeException e) {
            // Callers (e.g. the Auditor) must always make progress, so never propagate.
            log.warn()
                    .attr("ensemble", ensembleList)
                    .exception(e)
                    .log("Received exception while analyzing placement policy adherence of ensemble");
            return PlacementPolicyAdherence.FAIL;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    // this method should be called in readlock scope of 'rwLock'
    private PlacementPolicyAdherence checkPlacementPolicyAdherence(List<BookieId> ensembleList,
            int writeQuorumSize, int ackQuorumSize) {
        final int ensembleSize = ensembleList.size();
        final boolean checkDurability =
                enforceDurability && minRegionsForDurability > 1 && !disableDurabilityFeature.isAvailable();

        // Resolve every position of the ensemble once: write quorums overlap, so the same bookie would otherwise be
        // looked up writeQuorumSize times.
        final BookieNode[] nodes = new BookieNode[ensembleSize];
        final String[] regions = new String[ensembleSize];
        for (int i = 0; i < ensembleSize; i++) {
            BookieId bookie = ensembleList.get(i);
            nodes[i] = knownBookies.get(bookie);
            regions[i] = nodes[i] != null ? getLocalRegion(nodes[i]) : getCachedRegionOrUnknown(bookie);
        }

        if (checkDurability && enableValidation) {
            Set<String> resolvedRegionsInEnsemble = new HashSet<>();
            for (String region : regions) {
                if (!UNKNOWN_REGION.equals(region)) {
                    resolvedRegionsInEnsemble.add(region);
                }
            }
            if (resolvedRegionsInEnsemble.size() < Math.min(ensembleSize, minRegionsForDurability)) {
                return PlacementPolicyAdherence.FAIL;
            }
        }

        PlacementPolicyAdherence adherence = PlacementPolicyAdherence.MEETS_STRICT;
        for (int i = 0; i < ensembleSize; i++) {
            // region -> known bookies of the write quorum in that region
            Map<String, Set<BookieId>> bookiesPerRegion = new HashMap<>();
            // resolved region -> number of bookies (known or not) of the write quorum in that region
            Map<String, Integer> countPerResolvedRegion = new HashMap<>();
            // number of bookies (known or not) of the write quorum whose region is unresolved
            int unresolvedCount = 0;
            for (int j = 0; j < writeQuorumSize; j++) {
                int position = (i + j) % ensembleSize;
                BookieId bookie = ensembleList.get(position);
                if (UNKNOWN_REGION.equals(regions[position])) {
                    unresolvedCount++;
                } else {
                    countPerResolvedRegion.merge(regions[position], 1, Integer::sum);
                }
                BookieNode bookieNode = nodes[position];
                if (bookieNode == null) {
                    log.debug()
                            .attr("bookie", bookie)
                            .log("Bookie is not in the list of knownBookies");
                    continue;
                }
                if (enforceMinNumRacksPerWriteQuorum && getDefaultRack().equals(bookieNode.getNetworkLocation())) {
                    return PlacementPolicyAdherence.FAIL;
                }
                bookiesPerRegion.computeIfAbsent(regions[position], r -> new HashSet<>()).add(bookie);
            }

            if (bookiesPerRegion.isEmpty()) {
                return PlacementPolicyAdherence.FAIL;
            }

            if (checkDurability) {
                // The failure of any (minRegionsForDurability - 1) regions must leave at least ackQuorumSize
                // bookies, i.e. those regions together hold at most (ackQuorumSize - 1) bookies. A bookie with an
                // unresolved region may be in any region, so it is assumed to be in one of the failing ones.
                List<Integer> counts = new ArrayList<>(countPerResolvedRegion.values());
                counts.sort(Collections.reverseOrder());
                int worstCaseLoss = unresolvedCount;
                for (int k = 0; k < Math.min(minRegionsForDurability - 1, counts.size()); k++) {
                    worstCaseLoss += counts.get(k);
                }
                if (worstCaseLoss > ackQuorumSize - 1) {
                    return PlacementPolicyAdherence.FAIL;
                }
            }

            // Unresolved regions are not independent regions, so they can never make a quorum strict.
            if (bookiesPerRegion.containsKey(UNKNOWN_REGION) || bookiesPerRegion.size() < writeQuorumSize) {
                // Not every bookie of the write quorum is verifiably in its own region: each region has to adhere
                // to the rack aware policy on its own.
                for (Map.Entry<String, Set<BookieId>> entry : bookiesPerRegion.entrySet()) {
                    TopologyAwareEnsemblePlacementPolicy policyWithinRegion = perRegionPlacement.get(entry.getKey());
                    if (policyWithinRegion == null) {
                        continue;
                    }
                    Set<BookieId> bookiesInRegion = entry.getValue();
                    if (policyWithinRegion.isEnsembleAdheringToPlacementPolicy(
                            new ArrayList<>(bookiesInRegion), bookiesInRegion.size(), 1)
                            == PlacementPolicyAdherence.FAIL) {
                        log.debug()
                                .attr("ensemble", ensembleList)
                                .attr("writeSetStart", i)
                                .attr("bookies", bookiesInRegion)
                                .attr("region", entry.getKey())
                                .log("Bookies in region don't adhere to the rack aware policy");
                        return PlacementPolicyAdherence.FAIL;
                    }
                }
                adherence = PlacementPolicyAdherence.MEETS_SOFT;
            }
        }
        return adherence;
    }

    /**
     * Finds a single-bookie replacement that makes a non adhering ensemble adhere to the region aware policy.
     *
     * <p>The rack aware implementation this class inherits judges incumbents by rack only, so it keeps replicas that
     * satisfy the rack rule even when the region or durability rule is what is violated, and never tries a bookie of
     * another region. Here every candidate is judged by {@link #isEnsembleAdheringToPlacementPolicy}, so the result
     * is valid by construction, and the target is picked at random among the best valid moves. Candidates in regions
     * where placement is disallowed by the feature flag are skipped, like in {@link #newEnsemble}. If no single move
     * adheres, a bounded multi-bookie relocation is tried (see {@link #relocateMoreThanOneBookie}); if that fails
     * too, an empty {@code FAIL} result is returned.
     */
    @Override
    public PlacementResult<List<BookieId>> replaceToAdherePlacementPolicy(int ensembleSize, int writeQuorumSize,
            int ackQuorumSize, Set<BookieId> excludeBookies, List<BookieId> currentEnsemble) {
        rwLock.readLock().lock();
        try {
            PlacementPolicyAdherence currentAdherence =
                    isEnsembleAdheringToPlacementPolicy(currentEnsemble, writeQuorumSize, ackQuorumSize);
            if (currentAdherence != PlacementPolicyAdherence.FAIL) {
                return PlacementResult.of(new ArrayList<>(currentEnsemble), currentAdherence);
            }
            Set<BookieId> excluded = new HashSet<>(excludeBookies);
            excluded.addAll(currentEnsemble);

            // Pick uniformly among the valid moves of the best grade (reservoir sampling), like the random selection
            // of newEnsemble and replaceBookie: always taking the first valid candidate would send every repair of
            // a cycle to the same bookie.
            List<BookieId> chosenStrict = null;
            List<BookieId> chosenSoft = null;
            int strictSeen = 0;
            int softSeen = 0;
            for (int i = 0; i < currentEnsemble.size(); i++) {
                for (Map.Entry<BookieId, BookieNode> knownBookie : knownBookies.entrySet()) {
                    BookieId candidate = knownBookie.getKey();
                    if (excluded.contains(candidate)
                            || !isPlacementAllowedInRegion(getLocalRegion(knownBookie.getValue()))) {
                        continue;
                    }
                    List<BookieId> trial = new ArrayList<>(currentEnsemble);
                    trial.set(i, candidate);
                    PlacementPolicyAdherence trialAdherence =
                            isEnsembleAdheringToPlacementPolicy(trial, writeQuorumSize, ackQuorumSize);
                    if (trialAdherence == PlacementPolicyAdherence.MEETS_STRICT) {
                        if (ThreadLocalRandom.current().nextInt(++strictSeen) == 0) {
                            chosenStrict = trial;
                        }
                    } else if (trialAdherence == PlacementPolicyAdherence.MEETS_SOFT) {
                        if (ThreadLocalRandom.current().nextInt(++softSeen) == 0) {
                            chosenSoft = trial;
                        }
                    }
                }
            }
            if (chosenStrict != null) {
                return PlacementResult.of(chosenStrict, PlacementPolicyAdherence.MEETS_STRICT);
            }
            if (chosenSoft != null) {
                return PlacementResult.of(chosenSoft, PlacementPolicyAdherence.MEETS_SOFT);
            }
            return relocateMoreThanOneBookie(ensembleSize, writeQuorumSize, ackQuorumSize, excludeBookies,
                    currentEnsemble);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /**
     * Fallback of {@link #replaceToAdherePlacementPolicy} when no single move adheres, for example when several
     * replicas violate a rack rule: the inherited relocation can move more than one bookie. It only knows about
     * racks, so the bookies of the regions where placement is disallowed are excluded from its search and the
     * complete result is judged again by the region aware check. It receives the exclusions of the caller, not the
     * current ensemble: the inherited relocation uses its exclusions to decide whether a position keeps its
     * current bookie, so excluding the incumbents would force it to move every replica.
     */
    // this method should be called in readlock scope of 'rwLock'
    private PlacementResult<List<BookieId>> relocateMoreThanOneBookie(int ensembleSize, int writeQuorumSize,
            int ackQuorumSize, Set<BookieId> excludeBookies, List<BookieId> currentEnsemble) {
        Set<BookieId> excludedForRelocation = new HashSet<>(excludeBookies);
        for (Map.Entry<BookieId, BookieNode> knownBookie : knownBookies.entrySet()) {
            if (!isPlacementAllowedInRegion(getLocalRegion(knownBookie.getValue()))) {
                excludedForRelocation.add(knownBookie.getKey());
            }
        }
        PlacementResult<List<BookieId>> relocated = super.replaceToAdherePlacementPolicy(ensembleSize,
                writeQuorumSize, ackQuorumSize, excludedForRelocation, currentEnsemble);
        if (relocated.getAdheringToPolicy() != PlacementPolicyAdherence.FAIL) {
            List<BookieId> result = relocated.getResult();
            PlacementPolicyAdherence adherence =
                    isEnsembleAdheringToPlacementPolicy(result, writeQuorumSize, ackQuorumSize);
            boolean placementAllowed = result.size() == currentEnsemble.size();
            for (int i = 0; placementAllowed && i < result.size(); i++) {
                BookieId bookie = result.get(i);
                placementAllowed = bookie.equals(currentEnsemble.get(i))
                        || isPlacementAllowedInRegion(getLocalRegion(knownBookies.get(bookie)));
            }
            if (adherence != PlacementPolicyAdherence.FAIL && placementAllowed) {
                return PlacementResult.of(result, adherence);
            }
        }
        log.warn()
                .attr("ensemble", currentEnsemble)
                .log("No bookie replacement makes the ensemble adhere to the placement policy");
        return PlacementResult.of(Collections.emptyList(), PlacementPolicyAdherence.FAIL);
    }

    @Override
    public void updateBookieInfo(Map<BookieId, BookieInfoReader.BookieInfo> bookieInfoMap) {
        super.updateBookieInfo(bookieInfoMap);
        for (TopologyAwareEnsemblePlacementPolicy policy : perRegionPlacement.values()) {
            policy.updateBookieInfo(bookieInfoMap);
        }
    }
}
