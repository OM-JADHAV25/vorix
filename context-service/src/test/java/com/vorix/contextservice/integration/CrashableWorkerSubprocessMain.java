package com.vorix.contextservice.integration;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

/**
 * External OS JVM subprocess used by AUDIT-05D to test physical Process.destroyForcibly() crash recovery.
 *
 * Connects to the real PostgreSQL 16 Testcontainer and real Kafka broker:
 * 1. Polls a Kafka record with enable.auto.commit=false and does NOT commit the offset.
 * 2. Opens an uncommitted PostgreSQL transaction inserting into consumed_events.
 * 3. On a separate connection, claims the target QUEUED job with a 2-second lease (committed RUNNING lease).
 * 4. Emits SUBPROCESS_HOLDING_TX_AND_LEASE to stdout and blocks until killed via Process.destroyForcibly().
 */
public final class CrashableWorkerSubprocessMain {

    public static final String READY_SIGNAL = "SUBPROCESS_HOLDING_TX_AND_LEASE";

    public static void main(String[] args) throws Exception {
        String jdbcUrl = args[0];
        String dbUser = args[1];
        String dbPass = args[2];
        String kafkaBrokers = args[3];
        String topic = args[4];
        String groupId = args[5];
        UUID uncommittedEventId = UUID.fromString(args[6]);
        UUID jobId = UUID.fromString(args[7]);
        String workerInstanceId = args[8];

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProps.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000");
        consumerProps.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "2000");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
             Connection uncommittedTxConn = DriverManager.getConnection(jdbcUrl, dbUser, dbPass);
             Connection leaseConn = DriverManager.getConnection(jdbcUrl, dbUser, dbPass)) {

            consumer.subscribe(List.of(topic));
            int polled = 0;
            long deadline = System.currentTimeMillis() + 15_000;
            while (polled == 0 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                polled = records.count();
            }
            if (polled == 0) {
                throw new IllegalStateException("Subprocess failed to poll Kafka record within 15s");
            }

            // 1. Open uncommitted PostgreSQL inbox transaction (must roll back automatically when OS kills JVM)
            uncommittedTxConn.setAutoCommit(false);
            try (PreparedStatement ps = uncommittedTxConn.prepareStatement("""
                    INSERT INTO consumed_events (consumer_name, event_id, processed_at)
                    VALUES ('crash-subprocess-consumer', ?, clock_timestamp())
                    """)) {
                ps.setObject(1, uncommittedEventId);
                ps.executeUpdate();
            }

            // 2. Claim the job with a committed 2-second lease as workerInstanceId (fencing_token -> 1)
            leaseConn.setAutoCommit(true);
            try (PreparedStatement ps = leaseConn.prepareStatement("""
                    UPDATE context_indexing_jobs
                    SET status = 'RUNNING',
                        attempt_count = attempt_count + 1,
                        fencing_token = fencing_token + 1,
                        locked_by = ?,
                        locked_at = clock_timestamp(),
                        lease_expires_at = clock_timestamp() + interval '2 seconds',
                        updated_at = clock_timestamp()
                    WHERE job_id = ?
                      AND status = 'QUEUED'
                    RETURNING fencing_token
                    """)) {
                ps.setString(1, workerInstanceId);
                ps.setObject(2, jobId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        throw new IllegalStateException("Subprocess failed to claim job " + jobId);
                    }
                    long token = rs.getLong(1);
                    System.out.println(READY_SIGNAL + " fencingToken=" + token + " polled=" + polled);
                    System.out.flush();
                }
            }

            // Hold uncommitted transaction, unacknowledged Kafka poll, and active lease until forcibly killed
            Thread.sleep(60_000L);
        }
    }
}
