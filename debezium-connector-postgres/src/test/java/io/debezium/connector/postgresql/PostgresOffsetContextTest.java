/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import org.junit.Before;
import org.junit.Test;

import io.debezium.connector.postgresql.connection.Lsn;
import io.debezium.connector.postgresql.connection.ReplicationMessage.Operation;
import io.debezium.connector.postgresql.connection.TransactionMessage;
import io.debezium.connector.postgresql.connection.pgoutput.PgOutputMessageDecoder;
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
    @FixFor("DBZ-5070")
    public void shouldNotResetLsnWhenLastCommitLsnIsNull() throws Exception {
        final Map<String, Object> offsetValues = new HashMap<>();
        offsetValues.put(SourceInfo.LSN_KEY, 12345L);
        offsetValues.put(SourceInfo.TIMESTAMP_USEC_KEY, 67890L);
        offsetValues.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, null);

        final PostgresOffsetContext offsetContext = (PostgresOffsetContext) offsetLoader.load(offsetValues);
        assertThat(offsetContext.lsn()).isEqualTo(Lsn.valueOf(12345L));
    }

    @Test
    public void shouldCarryBeginFinalLsnAcrossBatchesAndRestart() throws Exception {
        Map<String, ?> checkpoint = Map.of("lsn", 90L, "lsn_proc", 90L, "lsn_commit", 80L);
        for (long row : new long[]{ 100, 120 }) {
            PostgresOffsetContext context = (PostgresOffsetContext) offsetLoader.load(checkpoint);
            assertThat(context.getOffset().get("tx_final_lsn")).isNull();
            PgOutputMessageDecoder decoder = new PgOutputMessageDecoder(null, null);
            ByteBuffer begin = ByteBuffer.allocate(21).put((byte) 'B').putLong(300).putLong(0).putInt(42);
            decoder.processMessage(begin.flip(), message -> context.updateTransaction((TransactionMessage) message), null);
            for (Operation op : new Operation[]{ Operation.INSERT, Operation.UPDATE, Operation.DELETE }) {
                context.updateWalPosition(Lsn.valueOf(row), Lsn.valueOf(row), Instant.EPOCH, 42L, null, op);
                checkpoint = context.getOffset();
                assertThat(checkpoint.get("tx_final_lsn")).isEqualTo(300L);
                assertThat(checkpoint.get("lsn_commit")).isEqualTo(80L);
                assertThat(checkpoint.get("lsn_proc")).isEqualTo(row);
            }
            ByteBuffer commit = ByteBuffer.allocate(26).put((byte) 'C').put((byte) 0).putLong(300).putLong(330).putLong(0);
            decoder.processMessage(commit.flip(), message -> context.updateTransaction((TransactionMessage) message), null);
            assertThat(context.getOffset().get("tx_final_lsn")).isNull();
        }
    }
}
