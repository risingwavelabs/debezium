/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.debezium.embedded.Connect;
import io.debezium.embedded.async.AsyncEmbeddedEngine;
import io.debezium.engine.DebeziumEngine;

public class PostgresValidationIT {
    @Rule
    public TemporaryFolder directory = new TemporaryFolder();

    @Test(timeout = 30000)
    public void shutdownReleasesBlockedValidationSession() throws Exception {
        checkBlockedValidation(true);
    }

    @Test(timeout = 30000)
    public void validationTimeoutReleasesBlockedSession() throws Exception {
        checkBlockedValidation(false);
    }

    private void checkBlockedValidation(boolean requestShutdown) throws Exception {
        var props = TestHelper.defaultConfig()
                .with("name", "blocked-validation")
                .with("connector.class", PostgresConnector.class.getName())
                .with("connection.validation.timeout.ms", requestShutdown ? 120000 : 5000)
                .with("internal.task.management.timeout.ms", 1500)
                .with("offset.storage.file.filename", directory.getRoot().toPath().resolve("offsets").toString())
                .build().asProperties();
        var failure = new AtomicReference<Throwable>();
        var engine = (AsyncEmbeddedEngine<?>) DebeziumEngine.create(Connect.class)
                .using(props).using((success, message, error) -> failure.set(error)).notifying(record -> {
                }).build();
        var executor = Executors.newSingleThreadExecutor();
        try (var blocker = TestHelper.create(); var monitor = TestHelper.create()) {
            monitor.setAutoCommit(true);
            blocker.setAutoCommit(false);
            int blockerPid = blocker.queryAndMap("SELECT pg_backend_pid()", rs -> {
                rs.next();
                return rs.getInt(1);
            });
            blocker.executeWithoutCommitting("LOCK TABLE pg_catalog.pg_auth_members IN ACCESS EXCLUSIVE MODE");
            var run = executor.submit(engine);
            int pid = await().atMost(10, TimeUnit.SECONDS).until(() -> monitor.queryAndMap(
                    "SELECT pid FROM pg_stat_activity WHERE application_name = 'Debezium Validate Connection' AND "
                            + blockerPid + " = ANY(pg_blocking_pids(pid))",
                    rs -> rs.next() ? rs.getInt(1) : 0), id -> id != 0);
            if (requestShutdown) {
                engine.close();
            }
            engine.cleanupCompletion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            run.get(5, TimeUnit.SECONDS);
            if (!requestShutdown) {
                assertThat(failure.get()).hasMessageContaining("Connection validation timed out");
            }
            // Keep the role catalog locked until PostgreSQL confirms the backend has exited.
            await().atMost(5, TimeUnit.SECONDS).until(() -> monitor.queryAndMap(
                    "SELECT pid FROM pg_stat_activity WHERE pid = " + pid, rs -> !rs.next()));
        }
        finally {
            if (!engine.isShutdownRequested()) {
                engine.close();
            }
            executor.shutdownNow();
        }
    }
}
