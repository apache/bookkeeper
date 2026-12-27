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
package org.apache.bookkeeper.util;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.NullAppender;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.AfterTestExecutionCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.slf4j.Marker;
import org.slf4j.event.KeyValuePair;
import org.slf4j.event.Level;
import org.slf4j.event.LoggingEvent;

/**
 * A utility class for testing logger output.
 */
public class LoggerOutput implements BeforeEachCallback, AfterTestExecutionCallback, AfterEachCallback {

    private NullAppender logAppender;
    private List<LogEvent> capturedEvents;
    private final List<Consumer<List<LoggingEvent>>> logEventExpectations = new ArrayList<>();

    public void expect(Consumer<List<LoggingEvent>> expectation) {
        logEventExpectations.add(expectation);
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        LoggerContext lc = (LoggerContext) LogManager.getContext(false);
        logAppender = spy(NullAppender.createAppender(UUID.randomUUID().toString()));
        logAppender.start();
        capturedEvents = new CopyOnWriteArrayList<>();
        // Snapshot each event eagerly via toImmutable(): some logging
        // backends (e.g. slog's Log4j2Logger) reuse a thread-local
        // MutableLogEvent across calls, so capturing the reference
        // alone would have all captured events alias to the last
        // emit on each thread.
        doAnswer(invocation -> {
            LogEvent event = invocation.getArgument(0);
            capturedEvents.add(event.toImmutable());
            return null;
        }).when(logAppender).append(any(LogEvent.class));
        lc.getConfiguration().addAppender(logAppender);
        lc.getRootLogger().addAppender(lc.getConfiguration().getAppender(logAppender.getName()));
        lc.updateLoggers();
    }

    @Override
    public void afterTestExecution(ExtensionContext context) {
        if (context.getExecutionException().isEmpty() && !logEventExpectations.isEmpty()) {
            List<LoggingEvent> logEvents = capturedEvents.stream()
                    .map(LoggerOutput::toSlf4j)
                    .collect(Collectors.toList());
            for (Consumer<List<LoggingEvent>> expectation : logEventExpectations) {
                expectation.accept(logEvents);
            }
        }
    }

    @Override
    public void afterEach(ExtensionContext context) {
        if (logAppender != null) {
            LoggerContext lc = (LoggerContext) LogManager.getContext(false);
            lc.getRootLogger().removeAppender(lc.getConfiguration().getAppender(logAppender.getName()));
            lc.updateLoggers();
        }
        logEventExpectations.clear();
        capturedEvents = null;
    }

    private static LoggingEvent toSlf4j(LogEvent log4jEvent) {
        return new LoggingEvent() {
            @Override
            public Level getLevel() {
                switch (log4jEvent.getLevel().toString()) {
                    case "FATAL":
                    case "ERROR": return Level.ERROR;
                    case "WARN": return Level.WARN;
                    case "INFO": return Level.INFO;
                    case "DEBUG": return Level.DEBUG;
                    case "TRACE":
                    case "ALL":
                    case "OFF":
                    default: return Level.TRACE;
                }
            }

            @Override
            public String getLoggerName() {
                return log4jEvent.getLoggerName();
            }

            @Override
            public String getMessage() {
                return log4jEvent.getMessage().getFormattedMessage();
            }

            @Override
            public List<Object> getArguments() {
                return null;
            }

            @Override
            public String getThreadName() {
                return log4jEvent.getThreadName();
            }

            @Override
            public Object[] getArgumentArray() {
                return new Object[0];
            }

            @Override
            public List<Marker> getMarkers() {
                return null;
            }

            @Override
            public List<KeyValuePair> getKeyValuePairs() {
                return log4jEvent.getContextData().toMap().entrySet().stream()
                        .map(e -> new KeyValuePair(e.getKey(), e.getValue()))
                        .collect(Collectors.toList());
            }

            @Override
            public long getTimeStamp() {
                return log4jEvent.getTimeMillis();
            }

            @Override
            public Throwable getThrowable() {
                return log4jEvent.getThrown();
            }
        };
    }
}
