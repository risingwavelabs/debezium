/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import org.junit.Before;
import org.junit.Test;

import io.debezium.connector.postgresql.connection.Lsn;
import io.debezium.connector.postgresql.connection.ReplicationMessage.Operation;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.spi.OffsetContext;

/**
 * @author vjuranek
 */
public class PostgresOffsetContextTest {

    private PostgresConnectorConfig connectorConfig;
    private OffsetContext.Loader offsetLoader;

    @Before
    public void beforeEach() throws Exception {
        this.connectorConfig = new PostgresConnectorConfig(TestHelper.defaultConfig().build());
        this.offsetLoader = new PostgresOffsetContext.Loader(this.connectorConfig);
    }

    @Test
    public void transactionFinalLsnIsNotAResumePosition() {
        Map<String, Object> values = new HashMap<>();
        values.put(SourceInfo.LSN_KEY, 100L);
        values.put(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY, 100L);
        values.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, 80L);
        values.put(SourceInfo.TIMESTAMP_USEC_KEY, 12345L);
        PostgresOffsetContext context = (PostgresOffsetContext) offsetLoader.load(values);
        context.setTransactionFinalLsn(Lsn.valueOf(300L));
        context.updateWalPosition(Lsn.valueOf(100L), Lsn.valueOf(100L), Instant.EPOCH, 42L, null, Operation.UPDATE);
        Map<String, ?> offset = context.getOffset();
        assertThat(offset.get("lsn_tx")).isEqualTo(300L);
        assertThat(offset.get(SourceInfo.LSN_KEY)).isEqualTo(100L);
        assertThat(offset.get(PostgresOffsetContext.LAST_COMMIT_LSN_KEY)).isEqualTo(80L);
        assertThat(offset.get(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY)).isEqualTo(100L);
        assertThat(offsetLoader.load(offset).getOffset()).doesNotContainKey("lsn_tx");
        context.updateCommitPosition(Lsn.valueOf(320L), Lsn.valueOf(320L));
        assertThat(context.getOffset()).doesNotContainKey("lsn_tx");
    }

    @Test
    @FixFor("DBZ-5070")
    public void shouldNotResetLsnWhenLastCommitLsnIsNull() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.LSN_KEY, 12345L);
        offsetValues.put(SourceInfo.TIMESTAMP_USEC_KEY, 67890L);
        offsetValues.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, null);

        final PostgresOffsetContext offsetContext = (PostgresOffsetContext) offsetLoader.load(offsetValues);
        assertThat(offsetContext.lsn()).isEqualTo(Lsn.valueOf(12345L));
    }
}
