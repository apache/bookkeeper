/*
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
 */
package org.apache.bookkeeper.server.http.service;

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.CustomLog;
import org.apache.bookkeeper.bookie.LedgerStorage;
import org.apache.bookkeeper.common.util.JsonUtil;
import org.apache.bookkeeper.http.HttpServer;
import org.apache.bookkeeper.http.service.HttpEndpointService;
import org.apache.bookkeeper.http.service.HttpServiceRequest;
import org.apache.bookkeeper.http.service.HttpServiceResponse;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;


/**
 * HttpEndpointService that handle force trigger entry location compact requests.
 *
 * <p>The PUT method will trigger entry location compact on current bookie.
 *
 * <p>The GET method will get the entry location compact running or not.
 *
 * <p>The DELETE method requests cancellation of running entry location index compactions started by BookKeeper
 * through PUT or the garbage collector. RocksDB manages its background compactions independently. Cancellation
 * applies to the current run. When {@code entryLocationCompactionInterval} is positive, the garbage collector can
 * start a new compaction at the next scheduled interval.
 *
 * <p>The response indicates whether BookKeeper accepted the cancellation request for each database.
 * Use GET to confirm that the requested compaction has stopped.
 * <pre>
 * {
 *   "/data1/bookkeeper/ledgers/current/locations": false,
 *   "/data2/bookkeeper/ledgers/current/locations": true
 * }
 * </pre>
 */

@CustomLog
public class TriggerLocationCompactService implements HttpEndpointService {


    private final BookieServer bookieServer;
    private final List<String> entryLocationDBPath;

    public TriggerLocationCompactService(BookieServer bookieServer) {
        this.bookieServer = checkNotNull(bookieServer);
        this.entryLocationDBPath = bookieServer.getBookie().getLedgerStorage().getEntryLocationDBPath();
    }

    @Override
    public HttpServiceResponse handle(HttpServiceRequest request) throws Exception {
        HttpServiceResponse response = new HttpServiceResponse();
        LedgerStorage ledgerStorage = bookieServer.getBookie().getLedgerStorage();

        if (HttpServer.Method.PUT.equals(request.getMethod())) {
            String requestBody = request.getBody();
            String output = "Not trigger Entry Location RocksDB compact.";

            if (StringUtils.isBlank(requestBody)) {
                output = "Empty request body";
                response.setBody(output);
                response.setCode(HttpServer.StatusCode.BAD_REQUEST);
                return response;
            }

            try {
                @SuppressWarnings("unchecked")
                Map<String, Object> configMap = JsonUtil.fromJson(requestBody, HashMap.class);
                Boolean isEntryLocationCompact = (Boolean) configMap
                        .getOrDefault("entryLocationRocksDBCompact", false);
                String entryLocations = (String) configMap.getOrDefault("entryLocations", "");

                if (!isEntryLocationCompact) {
                    // If entryLocationRocksDBCompact is false, doing nothing.
                    response.setBody(output);
                    response.setCode(HttpServer.StatusCode.OK);
                    return response;
                }
                if (StringUtils.isNotBlank(entryLocations)) {
                    // Specified trigger RocksDB compact entryLocations.
                    Set<String> locations = Sets.newHashSet(entryLocations.trim().split(","));
                    if (CollectionUtils.isSubCollection(locations, entryLocationDBPath)) {
                        ledgerStorage.entryLocationCompact(Lists.newArrayList(locations));
                        output = String.format("Triggered entry Location RocksDB: %s compact on bookie:%s.",
                                entryLocations, bookieServer.getBookieId());
                        response.setCode(HttpServer.StatusCode.OK);
                    } else {
                        output = String.format("Specified trigger compact entryLocations: %s is invalid. "
                                + "Bookie entry location RocksDB path: %s.", entryLocations, entryLocationDBPath);
                        response.setCode(HttpServer.StatusCode.BAD_REQUEST);
                    }
                } else {
                    // Not specified trigger compact entryLocations, trigger compact for all entry location.
                    ledgerStorage.entryLocationCompact();
                    output = "Triggered entry Location RocksDB compact on bookie:" + bookieServer.getBookieId();
                    response.setCode(HttpServer.StatusCode.OK);
                }
            } catch (JsonUtil.ParseJsonException ex) {
                output = ex.getMessage();
                response.setCode(HttpServer.StatusCode.BAD_REQUEST);
                log.warn().attr("cause", ex.getMessage()).log("Trigger entry location index RocksDB compact failed");
            }

            String jsonResponse = JsonUtil.toJson(output);
            log.debug().attr("body", jsonResponse).log("output body");
            response.setBody(jsonResponse);
            return response;
        } else if (HttpServer.Method.GET == request.getMethod()) {
            Map<String, Boolean> compactStatus = ledgerStorage.isEntryLocationCompacting(entryLocationDBPath);
            String jsonResponse = JsonUtil.toJson(compactStatus);
            log.debug().attr("body", jsonResponse).log("output body");
            response.setBody(jsonResponse);
            response.setCode(HttpServer.StatusCode.OK);
            return response;
        } else if (HttpServer.Method.DELETE == request.getMethod()) {
            Map<String, String> params = request.getParams();
            String entryLocations = params == null ? "" : params.getOrDefault("entryLocations", "");
            List<String> locations = entryLocationDBPath;
            if (StringUtils.isNotBlank(entryLocations)) {
                Set<String> specifiedLocations = Sets.newHashSet(entryLocations.trim().split(","));
                if (!CollectionUtils.isSubCollection(specifiedLocations, entryLocationDBPath)) {
                    String output = String.format("Specified cancel compact entryLocations: %s is invalid. "
                                    + "Bookie entry location RocksDB path: %s.",
                            entryLocations, entryLocationDBPath);
                    response.setBody(JsonUtil.toJson(output));
                    response.setCode(HttpServer.StatusCode.BAD_REQUEST);
                    return response;
                }
                locations = Lists.newArrayList(specifiedLocations);
            }
            Map<String, Boolean> cancelledCompactions = ledgerStorage.cancelEntryLocationCompaction(locations);
            log.info().attr("bookieId", bookieServer.getBookieId()).attr("locations", locations)
                    .attr("cancelledCompactions", cancelledCompactions)
                    .log("Requested entry location index RocksDB compaction cancellation");
            String jsonResponse = JsonUtil.toJson(cancelledCompactions);
            log.debug().attr("body", jsonResponse).log("output body");
            response.setBody(jsonResponse);
            response.setCode(HttpServer.StatusCode.OK);
            return response;
        } else {
            response.setCode(HttpServer.StatusCode.METHOD_NOT_ALLOWED);
            response.setBody("Not found method. Should be PUT to trigger entry location compact,"
                    + " GET to get entry location compact state, or DELETE to request its cancellation.");
            return response;
        }
    }
}
