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

package org.apache.bookkeeper.statelib.impl.rocksdb.checkpoint.dlog;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.distributedlog.DLSN;
import org.apache.distributedlog.LogRecord;
import org.apache.distributedlog.api.AsyncLogWriter;
import org.apache.distributedlog.api.DistributedLogManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit test of {@link DLOutputStream}.
 */
public class DLOutputStreamTest {

    private final IOException writeFailure = new IOException("write failed");
    private DistributedLogManager dlm;
    private AsyncLogWriter writer;
    private DLOutputStream out;

    @BeforeEach
    public void setUp() {
        dlm = mock(DistributedLogManager.class);
        writer = mock(AsyncLogWriter.class);
        when(writer.asyncClose()).thenReturn(FutureUtils.Void());
        when(dlm.asyncClose()).thenReturn(FutureUtils.Void());
        out = new DLOutputStream(dlm, writer);
    }

    private void failWrites(boolean failDataRecords, boolean failControlRecords) {
        when(writer.write(any(LogRecord.class))).thenAnswer(invocation -> {
            LogRecord record = invocation.getArgument(0);
            boolean fail = record.isControl() ? failControlRecords : failDataRecords;
            CompletableFuture<DLSN> result = fail
                ? FutureUtils.exception(writeFailure) : FutureUtils.value(DLSN.InitialDLSN);
            return result;
        });
    }

    @Test
    public void testFlushReportsFailedWrite() throws Exception {
        failWrites(true, false);
        out.write(1);
        assertSame(writeFailure, assertThrows(IOException.class, out::flush));
    }

    @Test
    public void testCloseReportsFailedWrite() throws Exception {
        failWrites(true, false);
        out.write(1);
        assertSame(writeFailure, assertThrows(IOException.class, out::close));
        verify(writer).asyncClose();
        verify(dlm).asyncClose();
    }

    @Test
    public void testCloseReleasesResourcesWhenControlRecordFails() throws Exception {
        failWrites(false, true);
        out.write(1);
        assertSame(writeFailure, assertThrows(IOException.class, out::close));
        verify(writer).asyncClose();
        verify(dlm).asyncClose();
    }

    @Test
    public void testCloseKeepsFirstFailure() throws Exception {
        failWrites(true, true);
        IOException dlmFailure = new IOException("close failed");
        // the writer can fail with the same exception as the write
        when(writer.asyncClose()).thenReturn(FutureUtils.exception(writeFailure));
        when(dlm.asyncClose()).thenReturn(FutureUtils.exception(dlmFailure));
        out.write(1);
        assertSame(writeFailure, assertThrows(IOException.class, out::close));
        assertArrayEquals(new Throwable[] {dlmFailure}, writeFailure.getSuppressed());
    }

    @Test
    public void testCloseWithoutFailure() throws Exception {
        failWrites(false, false);
        out.write(1);
        out.close();
        assertEquals(1, out.position());
        verify(writer).asyncClose();
        verify(dlm).asyncClose();
    }
}
