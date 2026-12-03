/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.common;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.util.Strings;
import io.debezium.util.Threads;

/**
 * Base class for Debezium's relational CDC {@link BaseSourceConnector} implementations. Provides functionality common to
 * all relational CDC connectors, such as validation.
 */
public abstract class RelationalBaseSourceConnector extends BaseSourceConnector {

    private static final Logger LOGGER = LoggerFactory.getLogger(RelationalBaseSourceConnector.class);

    private final StartupConnections startupConnections = new StartupConnections();

    @Override
    public Config validate(Map<String, String> connectorConfigs) {
        Configuration config = Configuration.from(connectorConfigs);

        // Validate all the individual fields, which is easy since don't make any of the fields invisible ...
        Map<String, ConfigValue> results = validateAllFields(config);

        if (Strings.isNullOrEmpty(config.getString(RelationalDatabaseConnectorConfig.PASSWORD))) {
            LOGGER.debug("The connection password is empty");
        }

        // Only if there are no config errors ...
        if (results.values().stream().allMatch(configValue -> configValue.errorMessages().isEmpty())) {
            // ... validate the connection too
            validateConnection(results, config);
        }

        return new Config(new ArrayList<>(results.values()));
    }

    /** The connection must be lazy: register before the first JDBC operation, and signal only after close. */
    protected final <T> T withStartupConnection(JdbcConnection connection, Runnable abort, StartupConnections.Operation<T> operation) throws SQLException {
        return startupConnections.run(abort, () -> {
            try (connection) {
                return operation.run();
            }
        });
    }

    protected final <T> T validateWithTimeout(String name, Duration timeout, JdbcConnection connection, Runnable abort, StartupConnections.Operation<T> operation)
            throws InterruptedException, ExecutionException, TimeoutException {
        var executor = Threads.newSingleThreadExecutor(getClass(), name, "connection-validation");
        try {
            var validation = executor.submit(() -> withStartupConnection(connection, abort, operation));
            return validation.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }
        catch (TimeoutException | InterruptedException e) {
            try {
                abort.run();
            }
            catch (RuntimeException failure) {
                e.addSuppressed(failure);
                LOGGER.warn("Failed to abort validation connection", failure);
            }
            throw e;
        }
        finally {
            executor.shutdownNow();
        }
    }

    /** Cancel validation and task-configuration connections before the embedded engine waits for initialization. */
    public void cancelValidation() {
        startupConnections.cancel();
    }

    /**
     * Validates connection to database.
     */
    protected abstract void validateConnection(Map<String, ConfigValue> configValues, Configuration config);
}
