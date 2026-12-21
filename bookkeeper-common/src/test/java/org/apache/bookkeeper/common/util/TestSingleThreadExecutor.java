/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.bookkeeper.common.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.collect.Lists;
import com.google.common.util.concurrent.Uninterruptibles;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Unit test for {@link SingleThreadExecutor}.
 */
public class TestSingleThreadExecutor {

    private static final ThreadFactory THREAD_FACTORY = new DefaultThreadFactory("test");

    @Test
    public void testSimple() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        AtomicInteger count = new AtomicInteger();

        assertEquals(0, ste.getSubmittedTasksCount());
        assertEquals(0, ste.getCompletedTasksCount());
        assertEquals(0, ste.getQueuedTasksCount());

        for (int i = 0; i < 10; i++) {
            ste.execute(() -> count.incrementAndGet());
        }

        assertEquals(10, ste.getSubmittedTasksCount());

        ste.submit(() -> {
        }).get();

        assertEquals(10, count.get());
        assertEquals(11, ste.getSubmittedTasksCount());

        Awaitility.await().untilAsserted(() -> assertEquals(11, ste.getCompletedTasksCount()));
        assertEquals(0, ste.getRejectedTasksCount());
        assertEquals(0, ste.getFailedTasksCount());
        assertEquals(0, ste.getQueuedTasksCount());
    }

    @Test
    public void testRejectWhenQueueIsFull() throws Exception {
        @Cleanup("shutdownNow")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY, 10, true);

        CyclicBarrier barrier = new CyclicBarrier(10 + 1);
        CountDownLatch startedLatch = new CountDownLatch(1);

        for (int i = 0; i < 10; i++) {
            int n = i;
            ste.execute(() -> {
                if (n == 0) {
                    startedLatch.countDown();
                } else {
                    try {
                        barrier.await();
                    } catch (InterruptedException | BrokenBarrierException e) {
                        // ignore
                    }
                }
            });
        }

        // Wait until the first task is already running in the thread
        startedLatch.await();

        // Next task should go through, because the runner thread has already pulled out 1 item from the
        // queue: the first tasks which is currently stuck
        ste.execute(() -> {
        });

        // Now the queue is really full and should reject tasks
        try {
            ste.execute(() -> {
            });
            fail("should have rejected the task");
        } catch (RejectedExecutionException e) {
            // Expected
        }

        assertTrue(ste.getSubmittedTasksCount() >= 11);
        assertTrue(ste.getRejectedTasksCount() >= 1);
        assertEquals(0, ste.getFailedTasksCount());
    }

    @Test
    public void testRejectWhenDrainToInProgressAndQueueIsEmpty() throws Exception {
        @Cleanup("shutdownNow")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY, 10, true);

        CountDownLatch waitedLatch = new CountDownLatch(1);
        List<Runnable> tasks = new ArrayList<>();

        for (int i = 0; i < 10; i++) {
            tasks.add(() -> {
                try {
                    // Block task to simulate an active, long-running task.
                    waitedLatch.await();
                } catch (Exception e) {
                    // ignored
                }
            });
        }
        ste.executeRunnableOrList(null, tasks);

        Awaitility.await().pollDelay(1, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(10, ste.getPendingTaskCount()));

        // Now the queue is really full and should reject tasks.
        assertThrows(RejectedExecutionException.class, () -> ste.execute(() -> {
        }));

        assertEquals(10, ste.getPendingTaskCount());
        assertEquals(1, ste.getRejectedTasksCount());
        assertEquals(0, ste.getFailedTasksCount());

        // Now we can unblock the waited tasks.
        waitedLatch.countDown();

        // Check the tasks are completed.
        Awaitility.await().pollDelay(1, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(0, ste.getPendingTaskCount()));

        // Invalid cases - should throw IllegalArgumentException.
        assertThrows(IllegalArgumentException.class, () -> ste.executeRunnableOrList(null, null));
        assertThrows(IllegalArgumentException.class, () -> ste.executeRunnableOrList(null, Collections.emptyList()));
        assertThrows(IllegalArgumentException.class, () -> ste.executeRunnableOrList(() -> {
        }, Lists.newArrayList(() -> {
        })));
    }

    @Test
    public void testBlockWhenQueueIsFull() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY, 10, false);

        CyclicBarrier barrier = new CyclicBarrier(10 + 1);

        for (int i = 0; i < 10; i++) {
            ste.execute(() -> {
                try {
                    barrier.await(1, TimeUnit.SECONDS);
                } catch (TimeoutException te) {
                    // ignore
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
        }

        assertEquals(10, ste.getQueuedTasksCount());

        ste.submit(() -> {
        }).get();

        assertEquals(11, ste.getSubmittedTasksCount());
        assertEquals(0, ste.getRejectedTasksCount());
    }

    @Test
    public void testShutdown() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        assertFalse(ste.isShutdown());
        assertFalse(ste.isTerminated());

        AtomicInteger count = new AtomicInteger();

        for (int i = 0; i < 3; i++) {
            ste.execute(() -> {
                try {
                    Thread.sleep(1000);
                    count.incrementAndGet();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            });
        }

        ste.shutdown();
        assertTrue(ste.isShutdown());
        assertFalse(ste.isTerminated());

        try {
            ste.execute(() -> {
            });
            fail("should have rejected the task");
        } catch (RejectedExecutionException e) {
            // Expected
        }

        ste.awaitTermination(10, TimeUnit.SECONDS);
        assertTrue(ste.isShutdown());
        assertTrue(ste.isTerminated());

        assertEquals(3, count.get());
    }

    @Test
    public void testShutdownNow() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        assertFalse(ste.isShutdown());
        assertFalse(ste.isTerminated());

        AtomicInteger count = new AtomicInteger();

        for (int i = 0; i < 3; i++) {
            ste.execute(() -> {
                try {
                    Thread.sleep(2000);
                    count.incrementAndGet();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            });

            // Ensure the 3 tasks are not picked up in one shot by the runner thread
            Thread.sleep(500);
        }

        List<Runnable> remainingTasks = ste.shutdownNow();
        assertEquals(2, remainingTasks.size());
        assertTrue(ste.isShutdown());

        try {
            ste.execute(() -> {
            });
            fail("should have rejected the task");
        } catch (RejectedExecutionException e) {
            // Expected
        }

        ste.awaitTermination(10, TimeUnit.SECONDS);
        assertTrue(ste.isShutdown());
        assertTrue(ste.isTerminated());

        assertEquals(0, count.get());
    }

    @Test
    public void testTasksWithException() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        AtomicInteger count = new AtomicInteger();

        for (int i = 0; i < 10; i++) {
            ste.execute(() -> {
                count.incrementAndGet();
                throw new RuntimeException("xyz");
            });
        }

        ste.submit(() -> {
        }).get();
        assertEquals(10, count.get());

        assertEquals(11, ste.getSubmittedTasksCount());
        Awaitility.await().untilAsserted(() -> assertEquals(1, ste.getCompletedTasksCount()));
        assertEquals(0, ste.getRejectedTasksCount());
        assertEquals(10, ste.getFailedTasksCount());
    }

    @Test
    public void testTasksWithNPE() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        AtomicInteger count = new AtomicInteger();
        String npeTest = null;

        for (int i = 0; i < 10; i++) {
            ste.execute(() -> {
                count.incrementAndGet();

                // Trigger the NPE exception
                System.out.println(npeTest.length());
            });
        }

        ste.submit(() -> {
        }).get();
        assertEquals(10, count.get());

        assertEquals(11, ste.getSubmittedTasksCount());
        Awaitility.await().untilAsserted(() -> assertEquals(1, ste.getCompletedTasksCount()));
        assertEquals(0, ste.getRejectedTasksCount());
        assertEquals(10, ste.getFailedTasksCount());
    }

    @Test
    public void testShutdownEmpty() throws Exception {
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);
        ste.shutdown();
        assertTrue(ste.isShutdown());

        ste.awaitTermination(10, TimeUnit.SECONDS);
        assertTrue(ste.isShutdown());
        assertTrue(ste.isTerminated());
    }

    @Test
    public void testAwaitTermination() throws Exception {
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);
        CountDownLatch taskCanFinish = new CountDownLatch(1);
        try {
            ste.execute(() -> Uninterruptibles.awaitUninterruptibly(taskCanFinish));
            ste.shutdown();

            assertFalse(ste.awaitTermination(100, TimeUnit.MILLISECONDS), "Terminated while running a task");

            taskCanFinish.countDown();
            assertTrue(ste.awaitTermination(10, TimeUnit.SECONDS), "Not terminated");
            assertTrue(ste.isTerminated());
        } finally {
            taskCanFinish.countDown();
        }
    }

    @Test
    @Timeout(10)
    public void testAwaitTerminationWithTimeoutUnderOneMillisecond() throws Exception {
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);
        CountDownLatch taskCanFinish = new CountDownLatch(1);
        try {
            ste.execute(() -> Uninterruptibles.awaitUninterruptibly(taskCanFinish));
            ste.shutdown();

            // returns without waiting for the running task
            assertFalse(ste.awaitTermination(0, TimeUnit.MILLISECONDS));
            assertFalse(ste.awaitTermination(500, TimeUnit.MICROSECONDS));
        } finally {
            taskCanFinish.countDown();
        }
    }

    @Test
    public void testExecutorQueueIsNotFixedSize() throws Exception {
        int n = 1_000_000;
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        CountDownLatch latch = new CountDownLatch(1);
        // First task is blocking
        ste.execute(() -> {
            try {
                latch.await();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        for (int i = 0; i < n; i++) {
            ste.execute(() -> {});
        }

        // Submit last task and wait for completion
        Future<?> future = ste.submit(() -> {});

        latch.countDown();

        future.get();
    }

    @Test
    public void testIsCurrentThread() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        assertFalse(ste.isCurrentThread());
        Callable<Boolean> onExecutorThread = ste::isCurrentThread;
        assertTrue(ste.submit(onExecutorThread).get(10, TimeUnit.SECONDS));
    }

    @Test
    public void testExecuteOrRunInlineOnOwnThread() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        // From the executor thread the task runs before executeOrRun returns, ahead of the queued task
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        CompletableFuture<List<String>> seenBeforeReturn = new CompletableFuture<>();
        ste.execute(() -> {
            ste.execute(() -> events.add("queued"));
            ste.executeOrRun(() -> events.add("inline"));
            seenBeforeReturn.complete(new ArrayList<>(events));
        });

        assertEquals(Lists.newArrayList("inline"), seenBeforeReturn.get(10, TimeUnit.SECONDS));
        Awaitility.await().until(() -> events.size() == 2);
        assertEquals(Lists.newArrayList("inline", "queued"), events);
        Awaitility.await().until(() -> ste.getCompletedTasksCount() == 3);
        assertEquals(3, ste.getSubmittedTasksCount());
        assertEquals(0, ste.getQueuedTasksCount());
    }

    @Test
    public void testExecuteOrRunFromOtherThreadIsQueued() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        // Hold the executor thread so that a queued task cannot run yet
        CountDownLatch release = new CountDownLatch(1);
        ste.execute(() -> {
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        AtomicReference<Thread> ranOn = new AtomicReference<>();
        ste.executeOrRun(() -> ranOn.set(Thread.currentThread()));
        assertNull(ranOn.get());

        release.countDown();
        Awaitility.await().until(() -> ranOn.get() != null);
        assertNotSame(Thread.currentThread(), ranOn.get());
        Callable<Boolean> ranOnExecutorThread = () -> ranOn.get() == Thread.currentThread();
        assertTrue(ste.submit(ranOnExecutorThread).get(10, TimeUnit.SECONDS));
    }

    @Test
    public void testExecuteOrRunRejectedAfterShutdown() throws Exception {
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        // Shut down from the executor thread itself: the inline path must reject like execute() does
        CompletableFuture<Boolean> rejectedInline = new CompletableFuture<>();
        ste.execute(() -> {
            ste.shutdown();
            try {
                ste.executeOrRun(() -> {
                });
                rejectedInline.complete(false);
            } catch (RejectedExecutionException e) {
                rejectedInline.complete(true);
            }
        });
        assertTrue(rejectedInline.get(10, TimeUnit.SECONDS));

        ste.awaitTermination(10, TimeUnit.SECONDS);
        assertThrows(RejectedExecutionException.class, () -> ste.executeOrRun(() -> {
        }));
    }

    @Test
    public void testExecuteOrRunInlineFailureIsIsolated() throws Exception {
        @Cleanup("shutdown")
        SingleThreadExecutor ste = new SingleThreadExecutor(THREAD_FACTORY);

        CompletableFuture<Boolean> submitterCompleted = new CompletableFuture<>();
        ste.execute(() -> {
            ste.executeOrRun(() -> {
                throw new RuntimeException("test");
            });
            submitterCompleted.complete(true);
        });

        assertTrue(submitterCompleted.get(10, TimeUnit.SECONDS));
        Awaitility.await().until(() -> ste.getCompletedTasksCount() == 1);
        assertEquals(1, ste.getFailedTasksCount());
        assertEquals(2, ste.getSubmittedTasksCount());
    }
}
