/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.MemoryOffsetBackingStore;
import org.junit.Test;

import io.debezium.engine.DebeziumEngine;

public class AsyncEmbeddedEnginePollingShutdownTest {
    private static CountDownLatch polling;
    private static CountDownLatch releasePolling;
    private static boolean failPolling;
    private static final AtomicInteger taskIds = new AtomicInteger();

    @Test(timeout = 10000)
    public void successfulPollingAfterEngineCompletionNotifiesOnce() throws Exception {
        externalShutdown(false, false);
    }

    @Test(timeout = 10000)
    public void failedPollingAfterEngineCompletionDoesNotNotify() throws Exception {
        externalShutdown(true, false);
    }

    @Test(timeout = 10000)
    public void cancelledPollingAfterEngineCompletionDoesNotNotify() throws Exception {
        externalShutdown(false, true);
    }

    private void externalShutdown(boolean fail, boolean cancel) throws Exception {
        polling = new CountDownLatch(2);
        releasePolling = new CountDownLatch(1);
        failPolling = fail;
        taskIds.set(0);
        var releaseRecords = new CountDownLatch(1);
        var recordEntered = new CountDownLatch(1);
        var pollingStopped = new AtomicInteger();
        var taskStopped = new AtomicInteger();
        int expectedNotifications = fail || cancel ? 0 : 1;
        var props = new Properties();
        props.setProperty("name", "polling-shutdown");
        props.setProperty("connector.class", Connector.class.getName());
        props.setProperty("tasks.max", "2");
        props.setProperty("offset.storage", MemoryOffsetBackingStore.class.getName());
        props.setProperty(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS.name(), "100");
        props.setProperty(AsyncEngineConfig.RECORD_PROCESSING_SHUTDOWN_TIMEOUT_MS.name(), "5000");
        var engine = (AsyncEmbeddedEngine<?>) new AsyncEmbeddedEngine.AsyncEngineBuilder<SourceRecord>()
                .using(props)
                .using(new DebeziumEngine.ConnectorCallback() {
                    @Override
                    public void pollingStopped() {
                        pollingStopped.incrementAndGet();
                    }

                    @Override
                    public void taskStopped() {
                        assertThat(pollingStopped.get()).isEqualTo(expectedNotifications);
                        taskStopped.incrementAndGet();
                    }
                })
                .notifying((records, committer) -> {
                }).build();
        var threads = Executors.newSingleThreadExecutor();
        try {
            var run = threads.submit(engine);
            assertThat(polling.await(5, TimeUnit.SECONDS)).isTrue();
            // Hold record-service draining so polling can finish without being interrupted or
            // cancelled by shutdown. No wall-clock sleep is needed to reproduce the race.
            var recordService = (ExecutorService) field(engine, "recordService");
            recordService.submit(() -> {
                recordEntered.countDown();
                releaseRecords.await();
                return null;
            });
            assertThat(recordEntered.await(5, TimeUnit.SECONDS)).isTrue();
            engine.close();
            // This guarantees the polling loop has returned, leaving notification to cleanup.
            run.get(5, TimeUnit.SECONDS);
            assertThat(engine.hasPendingCleanup()).isTrue();
            assertThat(pollingStopped.get()).isZero();
            @SuppressWarnings("unchecked")
            var futures = (List<Future<Void>>) field(engine, "pollingFutures");
            assertThat(futures).hasSize(2);
            if (cancel) {
                assertThat(futures.get(0).cancel(false)).isTrue();
            }
            releasePolling.countDown();
            int failures = 0;
            for (Future<Void> future : futures) {
                try {
                    future.get(2, TimeUnit.SECONDS);
                }
                catch (ExecutionException e) {
                    assertThat(fail).isTrue();
                    assertThat(e).hasCauseInstanceOf(IllegalStateException.class);
                    failures++;
                }
                catch (CancellationException e) {
                    assertThat(cancel).isTrue();
                }
            }
            assertThat(failures).isEqualTo(fail ? 1 : 0);
            releaseRecords.countDown();
            engine.cleanupCompletion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertThat(pollingStopped.get()).isEqualTo(expectedNotifications);
            assertThat(taskStopped.get()).isEqualTo(2);
            assertThat(engine.getShutdownFailure()).isNull();
            assertThat(engine.hasPendingCleanup()).isFalse();
            assertThatThrownBy(engine::close).isInstanceOf(IllegalStateException.class);
            assertThat(pollingStopped.get()).isEqualTo(expectedNotifications);
        }
        finally {
            releasePolling.countDown();
            releaseRecords.countDown();
            if (!engine.isShutdownRequested()) {
                engine.close();
            }
            threads.shutdownNow();
            engine.cleanupCompletion().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private static Object field(AsyncEmbeddedEngine<?> engine, String name) throws Exception {
        var field = AsyncEmbeddedEngine.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(engine);
    }

    public static class Connector extends DebeziumAsyncEngineTestUtils.MultiTaskSimpleSourceConnector {
        @Override
        public Class<? extends Task> taskClass() {
            return PollTask.class;
        }
    }

    public static class PollTask extends SourceTask {
        private final int id = taskIds.incrementAndGet();

        @Override
        public String version() {
            return "1";
        }

        @Override
        public void start(Map<String, String> props) {
        }

        @Override
        public void stop() {
        }

        @Override
        public List<SourceRecord> poll() throws InterruptedException {
            polling.countDown();
            releasePolling.await();
            if (failPolling && id == 2) {
                throw new IllegalStateException("poll failed");
            }
            return List.of();
        }
    }
}
