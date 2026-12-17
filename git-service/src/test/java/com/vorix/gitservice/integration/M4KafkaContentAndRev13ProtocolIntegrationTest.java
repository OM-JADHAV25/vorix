package com.vorix.gitservice.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.client.GitHubContentClient;
import com.vorix.gitservice.client.GitHubContentClient.GitHubArchiveStream;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.GitHubInstallation;
import com.vorix.gitservice.domain.repository.ConnectedRepositoryRepository;
import com.vorix.gitservice.domain.repository.GitHubInstallationRepository;
import com.vorix.gitservice.exception.LifecycleInvariantViolationException;
import com.vorix.gitservice.exception.VorixProblemException;
import com.vorix.gitservice.security.jwt.JwksJwtVerifier;
import com.vorix.gitservice.service.content.SafeTarArchiveValidator;
import com.vorix.gitservice.service.event.AnalysisEventFactory;
import com.vorix.gitservice.service.event.RepositoryLinkVersionStateMachine;
import com.vorix.gitservice.service.event.RepositoryLinkVersionStateMachine.*;
import io.jsonwebtoken.Jwts;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.*;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 3,
        topics = {"vorix.git.repository.events", "vorix.project.lifecycle", "vorix.project.lifecycle.dlq"}
)
class M4KafkaContentAndRev13ProtocolIntegrationTest extends PostgresTestSupport {

    private static KeyPair signingKeyPair;

    @Autowired private MockMvc mockMvc;
    @Autowired private JwksJwtVerifier jwtVerifier;
    @Autowired private GitHubInstallationRepository installationRepository;
    @Autowired private ConnectedRepositoryRepository repoRepository;
    @Autowired private SafeTarArchiveValidator tarValidator;
    @Autowired private AnalysisEventFactory eventFactory;
    @Autowired private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired private EmbeddedKafkaBroker embeddedKafkaBroker;
    @Autowired private JdbcClient jdbcClient;
    @Autowired private TransactionTemplate transactionTemplate;
    @Autowired private ObjectMapper objectMapper;

    @MockitoBean private GitHubContentClient contentClient;

    @BeforeAll
    static void initKeys() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        signingKeyPair = kpg.generateKeyPair();
    }

    @Test
    void shouldPublishAndConsumeV2EnvelopeOverRealKafkaAndValidateAgainstContractSchema() throws Exception {
        GitHubInstallation inst = createInstallation(810_001L, true);
        ConnectedRepository repo = createRepository(inst, 810_001L, 77L, 3L, true);
        var envelope = eventFactory.createRepositoryLinkedEvent(repo, UUID.randomUUID(), "req-1");
        String json = objectMapper.writeValueAsString(envelope);

        // Contract validation against /contracts/events/v2/event-envelope-v2.schema.json and repository-linked-v2.schema.json
        JsonNode schema = objectMapper.readTree(Files.readString(Path.of("../contracts/events/v2/event-envelope-v2.schema.json")));
        JsonNode linkedPayloadSchema = objectMapper.readTree(Files.readString(Path.of("../contracts/events/v2/repository-linked-v2.schema.json")));
        JsonNode eventNode = objectMapper.readTree(json);
        for (JsonNode reqField : schema.get("required")) {
            assertTrue(eventNode.has(reqField.asText()), "Missing required v2.0 contract field: " + reqField.asText());
        }
        JsonNode payloadNode = eventNode.get("payload");
        for (JsonNode reqField : linkedPayloadSchema.get("required")) {
            assertTrue(payloadNode.has(reqField.asText()), "Missing required REPOSITORY_LINKED payload field: " + reqField.asText());
        }
        assertEquals("2.0", eventNode.get("eventVersion").asText());
        assertEquals(repo.getId().toString(), eventNode.get("partitionKey").asText());

        // Validate REPOSITORY_UNLINKED payload against repository-unlinked-v2.schema.json
        var unlinkEnvelope = eventFactory.createRepositoryUnlinkedEvent(repo, 77L, "USER_UNLINKED", "req-2");
        JsonNode unlinkNode = objectMapper.readTree(objectMapper.writeValueAsString(unlinkEnvelope));
        JsonNode unlinkedPayloadSchema = objectMapper.readTree(Files.readString(Path.of("../contracts/events/v2/repository-unlinked-v2.schema.json")));
        for (JsonNode reqField : unlinkedPayloadSchema.get("required")) {
            assertTrue(unlinkNode.get("payload").has(reqField.asText()), "Missing required REPOSITORY_UNLINKED payload field: " + reqField.asText());
        }

        // Real Kafka broker round-trip
        kafkaTemplate.send("vorix.git.repository.events", envelope.partitionKey(), json).get();

        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(embeddedKafkaBroker, "m4-test-group", false);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<String, String>(consumerProps).createConsumer()) {
            embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "vorix.git.repository.events");
            ConsumerRecords<String, String> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
            assertFalse(records.isEmpty());
            boolean matched = false;
            for (var rec : records) {
                if (repo.getId().toString().equals(rec.key()) && rec.value().contains("REPOSITORY_LINKED")) {
                    matched = true;
                }
            }
            assertTrue(matched, "Expected v2.0 REPOSITORY_LINKED record partitioned by repositoryId");
        }
    }

    @Test
    void shouldServeAllFiveInternalGitContentApisAndEnforceScopeSafetyAndRateLimits() throws Exception {
        jwtVerifier.registerVerificationKeyForTest("m4-k1", (RSAPublicKey) signingKeyPair.getPublic());
        String validSvcJwt = mintServiceToken("m4-k1", "context-service", "git-service", "internal:git:content:read");
        String wrongScopeJwt = mintServiceToken("m4-k1", "context-service", "git-service", "internal:projects:read");

        GitHubInstallation inst = createInstallation(820_001L, true);
        ConnectedRepository repo = createRepository(inst, 820_001L, 88L, 4L, true);

        // Wrong scope -> 403
        mockMvc.perform(get("/internal/v1/repositories/" + repo.getId())
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + wrongScopeJwt))
                .andExpect(status().isForbidden());

        // 1. Metadata + X-Vorix-Link-Version header
        mockMvc.perform(get("/internal/v1/repositories/" + repo.getId())
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + validSvcJwt))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Vorix-Link-Version", "4"))
                .andExpect(jsonPath("$.projectId").value(88))
                .andExpect(jsonPath("$.linkVersion").value(4));

        // 2. Truncated Tree detection + symlink/submodule mode classification
        when(contentClient.getJson(eq(820_001L), contains("/git/trees/main"))).thenReturn(objectMapper.readTree("""
                {
                  "sha": "treesha1",
                  "truncated": true,
                  "tree": [
                    { "path": "src/App.java", "sha": "blob1", "mode": "100644", "type": "blob", "size": 120 },
                    { "path": "link.txt", "sha": "sym1", "mode": "120000", "type": "blob", "size": 10 },
                    { "path": "submod", "sha": "sub1", "mode": "160000", "type": "commit" }
                  ]
                }
                """));
        mockMvc.perform(get("/internal/v1/repositories/" + repo.getId() + "/tree?ref=main&recursive=true")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + validSvcJwt))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.truncated").value(true))
                .andExpect(jsonPath("$.retrievalStatus").value("PARTIAL_TRUNCATED"))
                .andExpect(jsonPath("$.entries[1].entryType").value("SYMLINK"))
                .andExpect(jsonPath("$.entries[2].entryType").value("SUBMODULE"));

        // 3. Compare with REMOVED and RENAMED previousPath + truncated detection
        when(contentClient.getJson(eq(820_001L), contains("/compare/base1...head1"))).thenReturn(objectMapper.readTree("""
                {
                  "status": "ahead",
                  "ahead_by": 2,
                  "behind_by": 0,
                  "total_commits": 2,
                  "files": [
                    { "filename": "src/New.java", "previous_filename": "src/Old.java", "status": "renamed", "sha": "b2", "additions": 3, "deletions": 1 },
                    { "filename": "src/Deleted.java", "status": "removed", "sha": "b3", "additions": 0, "deletions": 20 }
                  ]
                }
                """));
        mockMvc.perform(get("/internal/v1/repositories/" + repo.getId() + "/compare?base=base1&head=head1")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + validSvcJwt))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ahead"))
                .andExpect(jsonPath("$.changedFiles[0].changeType").value("RENAMED"))
                .andExpect(jsonPath("$.changedFiles[0].previousPath").value("src/Old.java"))
                .andExpect(jsonPath("$.changedFiles[1].changeType").value("REMOVED"));

        // 4. Batched Blobs: MIME Base64 + LFS pointer + Binary + Symlink
        String mimeJava = Base64.getMimeEncoder(16, new byte[]{'\n'}).encodeToString("class A {}".getBytes(StandardCharsets.UTF_8));
        String lfsB64 = Base64.getEncoder().encodeToString("version https://git-lfs.github.com/spec/v1\noid sha256:abc\nsize 999\n".getBytes(StandardCharsets.UTF_8));
        when(contentClient.getJson(eq(820_001L), endsWith("/git/blobs/sha-java")))
                .thenReturn(objectMapper.readTree("{\"sha\":\"sha-java\",\"size\":10,\"encoding\":\"base64\",\"content\":\"" + mimeJava.replace("\n", "\\n") + "\"}"));
        when(contentClient.getJson(eq(820_001L), endsWith("/git/blobs/sha-lfs")))
                .thenReturn(objectMapper.readTree("{\"sha\":\"sha-lfs\",\"size\":65,\"encoding\":\"base64\",\"content\":\"" + lfsB64 + "\"}"));

        mockMvc.perform(post("/internal/v1/repositories/" + repo.getId() + "/blobs")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + validSvcJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "ref": "main",
                                  "items": [
                                    { "path": "A.java", "blobSha": "sha-java", "mode": "100644" },
                                    { "path": "model.bin", "blobSha": "sha-lfs", "mode": "100644" },
                                    { "path": "logo.png", "blobSha": "sha-png", "mode": "100644" },
                                    { "path": "sym", "blobSha": "sha-sym", "mode": "120000" }
                                  ]
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].status").value("COMPLETE"))
                .andExpect(jsonPath("$.items[0].content").value("class A {}"))
                .andExpect(jsonPath("$.items[1].status").value("SKIPPED_LFS"))
                .andExpect(jsonPath("$.items[2].status").value("SKIPPED_BINARY"))
                .andExpect(jsonPath("$.items[3].status").value("SKIPPED_SYMLINK"));

        // 5. Archive oversized rejection -> 413 Payload Too Large
        when(contentClient.openTarballStream(820_001L, "vorix", "repo-820001", "main"))
                .thenReturn(new GitHubArchiveStream(new ByteArrayInputStream(new byte[0]), 500_000_000L));
        mockMvc.perform(get("/internal/v1/repositories/" + repo.getId() + "/archive?ref=main")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + validSvcJwt))
                .andExpect(status().isContentTooLarge());

        // 6. Rate-limit 429 + Retry-After propagation
        when(contentClient.getJson(eq(820_001L), contains("/commits/main")))
                .thenThrow(new VorixProblemException(HttpStatus.TOO_MANY_REQUESTS, "GITHUB_RATE_LIMIT_EXCEEDED", "Too Many Requests", "Rate limited", 42L));
        mockMvc.perform(get("/internal/v1/repositories/" + repo.getId() + "/ref?ref=main")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + validSvcJwt))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string("Retry-After", "42"));

        // 7. Q-F4 Guarantee A active-versions authority endpoint
        mockMvc.perform(get("/internal/v1/projects/88/repositories/active-versions")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + validSvcJwt))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.projectId").value(88))
                .andExpect(jsonPath("$.repositories[0].repositoryId").value(repo.getId().toString()))
                .andExpect(jsonPath("$.repositories[0].linkVersion").value(4));
    }

    @Test
    void shouldRejectTarSlipAndSkipSymlinksInArchiveExtraction(@TempDir Path tempDir) throws Exception {
        // Tar-Slip entry (../escape.txt) must be rejected
        byte[] evilTarGz = buildTarGz(List.of(
                new TarEntrySpec("repo-sha/../../escape.txt", (byte) '0', "pwned".getBytes(StandardCharsets.UTF_8))
        ));
        assertThrows(VorixProblemException.class, () ->
                tarValidator.extractSafely(new ByteArrayInputStream(evilTarGz), tempDir.resolve("evil"),
                        10_000_000L, 10_000_000L, 1_000_000L, 1000, 100.0)
        );

        // Safe archive with regular file + symlink + LFS pointer
        byte[] safeTarGz = buildTarGz(List.of(
                new TarEntrySpec("repo-sha/src/Main.java", (byte) '0', "class Main {}".getBytes(StandardCharsets.UTF_8)),
                new TarEntrySpec("repo-sha/evil-link", (byte) '2', new byte[0]),
                new TarEntrySpec("repo-sha/data.lfs", (byte) '0', "version https://git-lfs.github.com/spec/v1\noid sha256:123\nsize 10\n".getBytes(StandardCharsets.UTF_8))
        ));
        var res = tarValidator.extractSafely(new ByteArrayInputStream(safeTarGz), tempDir.resolve("safe"),
                10_000_000L, 10_000_000L, 1_000_000L, 1000, 100.0);
        assertEquals(1, res.extractedFiles());
        assertEquals(1, res.skippedSymlinks());
        assertEquals(1, res.skippedBinaryOrLfs());
        assertTrue(Files.isRegularFile(tempDir.resolve("safe/src/Main.java")));
        assertFalse(Files.exists(tempDir.resolve("safe/evil-link")));
    }

    @Test
    void shouldEnforceLinkVersionStateMachineAndQF3ConcurrentBranchActivationCasInPostgres() throws Exception {
        // 1. Exact <, ==, > semantics for lifecycle vs push/PR events
        var state = new StateSnapshot(RepoState.LINKED, 42L, 3L);
        assertEquals(Decision.DISCARD_STALE, RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(state, "REPOSITORY_LINKED", 42L, 2L));
        assertEquals(Decision.IDEMPOTENT_NO_OP, RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(state, "REPOSITORY_LINKED", 42L, 3L));
        assertThrows(LifecycleInvariantViolationException.class, () ->
                RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(state, "REPOSITORY_UNLINKED", 42L, 3L));
        assertEquals(Decision.APPLY_LIFECYCLE, RepositoryLinkVersionStateMachine.evaluateLifecycleEvent(state, "REPOSITORY_UNLINKED", 42L, 4L));
        assertEquals(Decision.ACCEPT_WORK_EVENT, RepositoryLinkVersionStateMachine.evaluateWorkEvent(state, 42L, 3L));
        assertEquals(Decision.DISCARD_STALE, RepositoryLinkVersionStateMachine.evaluateWorkEvent(state, 42L, 2L));
        assertEquals(Decision.DEFER_FOR_RETRY_OUT_OF_ORDER, RepositoryLinkVersionStateMachine.evaluateWorkEvent(state, 42L, 4L));

        // 2. Q-F3 PostgreSQL CAS protocol against contracts/db/vorix_context_db_foundation.sql
        String ddl = Files.readString(Path.of("../contracts/db/vorix_context_db_foundation.sql"))
                .replaceAll("(?m)^\\s*--.*$", "");
        transactionTemplate.executeWithoutResult(tx -> {
            for (String stmt : ddl.split(";")) {
                String trimmed = stmt.trim();
                if (!trimmed.isEmpty()) {
                    jdbcClient.sql(trimmed).update();
                }
            }
        });

        UUID repoId = UUID.randomUUID();
        UUID genA = UUID.randomUUID();
        UUID genB = UUID.randomUUID();
        UUID genC = UUID.randomUUID();

        // Seed active commit A at activation_seq = 1
        transactionTemplate.executeWithoutResult(tx -> {
            jdbcClient.sql("""
                    INSERT INTO context_index_generations (generation_id, project_id, repository_id, link_version, ref_name, target_commit_sha, status)
                    VALUES (:gA, 42, :repo, 1, 'refs/heads/main', 'commit-A', 'ACTIVE'),
                           (:gB, 42, :repo, 1, 'refs/heads/main', 'commit-B', 'BUILDING'),
                           (:gC, 42, :repo, 1, 'refs/heads/main', 'commit-C', 'BUILDING')
                    """).param("gA", genA).param("gB", genB).param("gC", genC).param("repo", repoId).update();
            jdbcClient.sql("""
                    INSERT INTO context_branch_index_state (repository_id, link_version, ref_name, active_generation_id, active_commit_sha, activation_seq)
                    VALUES (:repo, 1, 'refs/heads/main', :gA, 'commit-A', 1)
                    """).param("repo", repoId).param("gA", genA).update();
        });

        // Both W1(commit-B) and W2(commit-C) observed activation_seq = 1.
        // W2 activates commit-C first -> CAS succeeds (1 row updated -> activation_seq becomes 2).
        int w2Updated = jdbcClient.sql("""
                UPDATE context_branch_index_state
                SET active_generation_id = :genC, active_commit_sha = 'commit-C', activation_seq = activation_seq + 1
                WHERE repository_id = :repo AND link_version = 1 AND ref_name = 'refs/heads/main' AND activation_seq = 1
                """).param("genC", genC).param("repo", repoId).update();
        assertEquals(1, w2Updated);

        // Stale W1(commit-B) tries CAS with observed activation_seq = 1 -> 0 rows updated! Never rolls back C to B!
        int w1Updated = jdbcClient.sql("""
                UPDATE context_branch_index_state
                SET active_generation_id = :genB, active_commit_sha = 'commit-B', activation_seq = activation_seq + 1
                WHERE repository_id = :repo AND link_version = 1 AND ref_name = 'refs/heads/main' AND activation_seq = 1
                """).param("genB", genB).param("repo", repoId).update();
        assertEquals(0, w1Updated);

        String activeSha = jdbcClient.sql("SELECT active_commit_sha FROM context_branch_index_state WHERE repository_id = :repo")
                .param("repo", repoId).query(String.class).single();
        assertEquals("commit-C", activeSha);
    }

    private GitHubInstallation createInstallation(long ghInstallId, boolean active) {
        LocalDateTime now = LocalDateTime.now();
        return installationRepository.save(GitHubInstallation.builder()
                .githubInstallationId(ghInstallId)
                .githubAccountId(ghInstallId + 100)
                .accountLogin("vorix")
                .accountType("Organization")
                .targetType("Organization")
                .active(active)
                .installedAt(now)
                .createdAt(now)
                .updatedAt(now)
                .build());
    }

    private ConnectedRepository createRepository(GitHubInstallation inst, long ghRepoId, Long projectId, long linkVersion, boolean active) {
        return repoRepository.save(ConnectedRepository.builder()
                .installation(inst)
                .githubRepositoryId(ghRepoId)
                .owner("vorix")
                .repositoryName("repo-" + ghRepoId)
                .fullName("vorix/repo-" + ghRepoId)
                .defaultBranch("main")
                .isPrivate(true)
                .projectId(projectId)
                .linkVersion(linkVersion)
                .isActive(active)
                .build());
    }

    private static String mintServiceToken(String kid, String sub, String aud, String scope) {
        Instant now = Instant.now();
        return Jwts.builder()
                .header().keyId(kid).and()
                .id(UUID.randomUUID().toString())
                .issuer("https://auth.vorix.internal")
                .audience().add(aud).and()
                .subject(sub)
                .claim("token_type", "SERVICE")
                .claim("scope", scope)
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(300)))
                .signWith((RSAPrivateKey) signingKeyPair.getPrivate(), Jwts.SIG.RS256)
                .compact();
    }

    private record TarEntrySpec(String name, byte typeFlag, byte[] content) {}

    private static byte[] buildTarGz(List<TarEntrySpec> entries) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos)) {
            for (TarEntrySpec entry : entries) {
                byte[] header = new byte[512];
                byte[] nameBytes = entry.name().getBytes(StandardCharsets.UTF_8);
                System.arraycopy(nameBytes, 0, header, 0, Math.min(nameBytes.length, 100));
                String sizeOctal = String.format("%011o\0", entry.content().length);
                System.arraycopy(sizeOctal.getBytes(StandardCharsets.US_ASCII), 0, header, 124, 12);
                header[156] = entry.typeFlag();
                gzos.write(header);
                if (entry.content().length > 0) {
                    gzos.write(entry.content());
                    int rem = entry.content().length % 512;
                    if (rem > 0) {
                        gzos.write(new byte[512 - rem]);
                    }
                }
            }
            gzos.write(new byte[1024]);
        }
        return baos.toByteArray();
    }
}
