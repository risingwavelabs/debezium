/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache License, Version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.common;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import io.debezium.DebeziumException;

/** Tracks JDBC operations whose connections must be abortable during startup. */
public final class StartupConnections {
    private final Map<CompletableFuture<Void>, Runnable> active = new HashMap<>();
    private boolean cancelled;

    @FunctionalInterface
    public interface Operation<T> {
        T run() throws SQLException;
    }

    /** Register cancellation before performing the first JDBC operation. */
    public <T> T run(Runnable abort, Operation<T> operation) throws SQLException {
        var finished = new CompletableFuture<Void>();
        synchronized (active) {
            if (cancelled) {
                throw new SQLException("Connector initialization cancelled by shutdown");
            }
            active.put(finished, abort);
        }
        try {
            return operation.run();
        }
        finally {
            synchronized (active) {
                active.remove(finished);
                finished.complete(null);
            }
        }
    }

    /** Prevent new operations, abort the active connections, and wait for their operations to return. */
    public void cancel() {
        Map<CompletableFuture<Void>, Runnable> pending;
        synchronized (active) {
            cancelled = true;
            pending = Map.copyOf(active);
        }
        DebeziumException abortFailure = null;
        for (Runnable abort : pending.values()) {
            try {
                abort.run();
            }
            catch (RuntimeException e) {
                if (abortFailure == null) {
                    abortFailure = new DebeziumException("Failed to abort startup connection", e);
                }
                else {
                    abortFailure.addSuppressed(e);
                }
            }
        }
        pending.keySet().forEach(CompletableFuture::join);
        if (abortFailure != null) {
            throw abortFailure;
        }
    }
}
