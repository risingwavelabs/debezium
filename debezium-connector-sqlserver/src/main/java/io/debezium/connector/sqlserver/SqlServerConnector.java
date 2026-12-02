/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import static io.debezium.config.ConfigurationNames.TASK_ID_PROPERTY_NAME;
import static io.debezium.connector.sqlserver.SqlServerConnectorConfig.DATABASE_NAMES;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.connector.common.RelationalBaseSourceConnector;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.TableId;
import io.debezium.util.Threads;

/**
 * The main connector class used to instantiate configuration and execution classes
 *
 * @author Jiri Pechanec
 *
 */
public class SqlServerConnector extends RelationalBaseSourceConnector {

    private static final Logger LOGGER = LoggerFactory.getLogger(SqlServerConnector.class);

    private Map<String, String> properties;
    private final Map<SqlServerConnection, CompletableFuture<Void>> activeValidations = new HashMap<>();
    private boolean validationCancelled;

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    public void start(Map<String, String> props) {
        this.properties = Collections.unmodifiableMap(new HashMap<>(props));
    }

    @Override
    public Class<? extends Task> taskClass() {
        return SqlServerConnectorTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        if (maxTasks > 1 && !properties.containsKey(DATABASE_NAMES.name())) {
            throw new IllegalArgumentException("Only a single connector task may be started in single-partition mode");
        }

        final SqlServerConnectorConfig config = new SqlServerConnectorConfig(Configuration.from(properties));

        try (SqlServerConnection connection = connect(config)) {
            return buildTaskConfigs(connection, config, maxTasks);
        }
        catch (SQLException e) {
            throw new IllegalArgumentException("Could not build task configs", e);
        }
    }

    private List<Map<String, String>> buildTaskConfigs(SqlServerConnection connection, SqlServerConnectorConfig config,
                                                       int maxTasks) {
        List<String> databaseNames = config.getDatabaseNames();

        // Initialize the database list for each task
        List<List<String>> databasesByTask = new ArrayList<>();
        final int numTasks = Math.min(maxTasks, config.getDatabaseNames().size());
        for (int i = 0; i < numTasks; i++) {
            databasesByTask.add(new ArrayList<>());
        }

        // Add each database to a task list via round-robin.
        for (int databaseNameIndex = 0; databaseNameIndex < databaseNames.size(); databaseNameIndex++) {
            int taskIndex = databaseNameIndex % numTasks;
            String realDatabaseName = connection.retrieveRealDatabaseName(databaseNames.get(databaseNameIndex));
            databasesByTask.get(taskIndex).add(realDatabaseName);
        }

        // Create a task config for each task, assigning each a list of database names.
        List<Map<String, String>> taskConfigs = new ArrayList<>();
        for (int taskIndex = 0; taskIndex < numTasks; taskIndex++) {
            String taskDatabases = String.join(",", databasesByTask.get(taskIndex));
            Map<String, String> taskProperties = new HashMap<>(properties);
            taskProperties.put(SqlServerConnectorConfig.DATABASE_NAMES.name(), taskDatabases);
            taskProperties.put(TASK_ID_PROPERTY_NAME, String.valueOf(taskIndex));
            taskConfigs.add(Collections.unmodifiableMap(taskProperties));
        }

        return taskConfigs;
    }

    @Override
    public void stop() {
    }

    @Override
    public ConfigDef config() {
        return SqlServerConnectorConfig.configDef();
    }

    @Override
    protected void validateConnection(Map<String, ConfigValue> configValues, Configuration config) {
        if (!configValues.get(DATABASE_NAMES.name()).errorMessages().isEmpty()) {
            return;
        }

        final SqlServerConnectorConfig sqlServerConfig = new SqlServerConnectorConfig(config);
        final ConfigValue hostnameValue = configValues.get(RelationalDatabaseConnectorConfig.HOSTNAME.name());
        final ConfigValue userValue = configValues.get(RelationalDatabaseConnectorConfig.USER.name());
        Duration timeout = sqlServerConfig.getConnectionValidationTimeout();
        SqlServerConnection connection = connect(sqlServerConfig);
        var executor = Threads.newSingleThreadExecutor(SqlServerConnector.class, sqlServerConfig.getLogicalName(), "connection-validation");
        try {
            var validation = executor.submit(() -> checkDatabaseAccess(connection, sqlServerConfig));
            List<String> inaccessible = validation.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (!inaccessible.isEmpty()) {
                userValue.addErrorMessage(String.format(
                        "User %s does not have access to CDC schema in the following databases: %s. This user can only be used in initial_only snapshot mode",
                        config.getString(RelationalDatabaseConnectorConfig.USER), String.join(", ", inaccessible)));
            }
        }
        catch (TimeoutException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
                hostnameValue.addErrorMessage("Connection validation interrupted");
            }
            else {
                hostnameValue.addErrorMessage("Connection validation timed out after " + timeout.toMillis() + " ms");
            }
            try {
                connection.forceClose();
            }
            catch (RuntimeException abortFailure) {
                hostnameValue.addErrorMessage("Failed to abort validation connection: " + abortFailure.getMessage());
            }
        }
        catch (ExecutionException e) {
            LOGGER.error("Connection validation failed", e.getCause());
            hostnameValue.addErrorMessage("Unable to connect. Check this and other connection properties. Error: " + e.getCause().getMessage());
        }
        finally {
            executor.shutdownNow();
        }
    }

    private List<String> checkDatabaseAccess(SqlServerConnection connection, SqlServerConnectorConfig config) throws SQLException {
        var finished = new CompletableFuture<Void>();
        synchronized (activeValidations) {
            if (validationCancelled) {
                throw new SQLException("Connection validation cancelled by shutdown");
            }
            activeValidations.put(connection, finished);
        }
        try (connection) {
            connection.execute("SELECT @@VERSION");
            LOGGER.debug("Successfully tested connection for {} with user '{}'", connection.connectionString(), connection.username());
            List<String> inaccessible = new ArrayList<>();
            if (config.getSnapshotMode() != SqlServerConnectorConfig.SnapshotMode.INITIAL_ONLY) {
                for (String databaseName : config.getDatabaseNames()) {
                    if (!connection.checkIfConnectedUserHasAccessToCDCTable(databaseName)) {
                        inaccessible.add(databaseName);
                    }
                }
            }
            return inaccessible;
        }
        finally {
            synchronized (activeValidations) {
                activeValidations.remove(connection);
                finished.complete(null);
            }
        }
    }

    @Override
    public void cancelValidation() {
        Map<SqlServerConnection, CompletableFuture<Void>> active;
        synchronized (activeValidations) {
            validationCancelled = true;
            active = Map.copyOf(activeValidations);
        }
        // A timed-out caller can return while JDBC is still reading. Await the worker's
        // connection close before publishing engine cleanup completion.
        DebeziumException abortFailure = null;
        for (SqlServerConnection connection : active.keySet()) {
            try {
                connection.forceClose();
            }
            catch (RuntimeException e) {
                if (abortFailure == null) {
                    abortFailure = new DebeziumException("Failed to abort SQL Server validation", e);
                }
                else {
                    abortFailure.addSuppressed(e);
                }
            }
        }
        active.values().forEach(CompletableFuture::join);
        if (abortFailure != null) {
            throw abortFailure;
        }
    }

    @Override
    protected Map<String, ConfigValue> validateAllFields(Configuration config) {
        return config.validate(SqlServerConnectorConfig.ALL_FIELDS);
    }

    private SqlServerConnection connect(SqlServerConnectorConfig sqlServerConfig) {
        return new SqlServerConnection(sqlServerConfig, null, Collections.emptySet(),
                sqlServerConfig.useSingleDatabase());
    }

    @SuppressWarnings("unchecked")
    @Override
    public List<TableId> getMatchingCollections(Configuration config) {
        final SqlServerConnectorConfig connectorConfig = new SqlServerConnectorConfig(config);
        final List<String> databaseNames = connectorConfig.getDatabaseNames();

        try (SqlServerConnection connection = connect(connectorConfig)) {
            List<TableId> tables = new ArrayList<>();
            databaseNames.forEach(databaseName -> {
                try {
                    tables.addAll(
                            connection.readTableNames(databaseName, null, null, new String[]{ "TABLE" }).stream()
                                    .filter(tableId -> connectorConfig.getTableFilters().dataCollectionFilter().isIncluded(tableId))
                                    .collect(Collectors.toList()));
                }
                catch (SQLException e) {
                    throw new DebeziumException(e);
                }
            });

            return tables;
        }
        catch (SQLException e) {
            throw new RuntimeException("Could not retrieve real database name", e);
        }
    }
}
