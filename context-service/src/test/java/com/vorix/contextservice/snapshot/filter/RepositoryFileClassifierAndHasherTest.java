package com.vorix.contextservice.snapshot.filter;

import com.vorix.contextservice.domain.enums.FileTier;
import com.vorix.contextservice.snapshot.filter.RepositoryFileClassifier.FileClassification;
import com.vorix.contextservice.snapshot.hash.ContentHasher;
import com.vorix.contextservice.snapshot.model.SnapshotFileManifestEntry;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RepositoryFileClassifierAndHasherTest {

    @Test
    void classifiesTier1Tier2AndAllTier3SkipCategoriesAccurately() {
        byte[] javaSrc = "public class Hello {}\n".getBytes(StandardCharsets.UTF_8);
        FileClassification java = RepositoryFileClassifier.classifyRegularFile("src/Hello.java", javaSrc, 1_048_576, 10_000);
        assertThat(java.tier()).isEqualTo(FileTier.TIER1_AST);
        assertThat(java.language()).isEqualTo("java");
        assertThat(java.skipReason()).isNull();

        FileClassification md = RepositoryFileClassifier.classifyRegularFile(".github/README.md", "# Doc\n".getBytes(StandardCharsets.UTF_8), 1_048_576, 10_000);
        assertThat(md.tier()).isEqualTo(FileTier.TIER2_TEXT);
        assertThat(md.hiddenFile()).isTrue();

        assertThat(RepositoryFileClassifier.classifyRegularFile("package-lock.json", "{}".getBytes(StandardCharsets.UTF_8), 1_048_576, 10_000).skipReason())
                .isEqualTo(RepositoryFileClassifier.SKIP_LOCKFILE);
        assertThat(RepositoryFileClassifier.classifyRegularFile("node_modules/pkg/index.js", "x".getBytes(StandardCharsets.UTF_8), 1_048_576, 10_000).skipReason())
                .isEqualTo(RepositoryFileClassifier.SKIP_VENDORED_OR_BUILD);
        assertThat(RepositoryFileClassifier.classifyRegularFile("web/app.min.js", "var a=1;".getBytes(StandardCharsets.UTF_8), 1_048_576, 10_000).skipReason())
                .isEqualTo(RepositoryFileClassifier.SKIP_GENERATED_OR_MINIFIED);
        assertThat(RepositoryFileClassifier.classifyRegularFile("src/raw.dat", new byte[]{65, 0, 66}, 1_048_576, 10_000).skipReason())
                .isEqualTo(RepositoryFileClassifier.SKIP_BINARY);
        assertThat(RepositoryFileClassifier.classifyRegularFile("src/bad.txt", new byte[]{(byte) 0xFF, (byte) 0xFE}, 1_048_576, 10_000).skipReason())
                .isEqualTo(RepositoryFileClassifier.SKIP_NON_UTF8);
        assertThat(RepositoryFileClassifier.classifyRegularFile("src/wide.txt", "a".repeat(200).getBytes(StandardCharsets.UTF_8), 1_048_576, 100).skipReason())
                .isEqualTo(RepositoryFileClassifier.SKIP_LINE_TOO_LONG);

        byte[] lfs = "version https://git-lfs.github.com/spec/v1\noid sha256:abcdef0123456789\nsize 999\n".getBytes(StandardCharsets.UTF_8);
        FileClassification lfsClass = RepositoryFileClassifier.classifyRegularFile("weights.bin", lfs, 1_048_576, 10_000);
        assertThat(lfsClass.skipReason()).isEqualTo(RepositoryFileClassifier.SKIP_GIT_LFS_POINTER);
        assertThat(lfsClass.gitLfsPointer()).isTrue();
    }

    @Test
    void gitBlobShaMatchesGitHashObjectAndManifestHashIsOrderIndependent() {
        // Known git hash-object value for "hello world\n" is 3b18e512dba79e4c8300dd08aeb37f8e728b8dad
        byte[] content = "hello world\n".getBytes(StandardCharsets.UTF_8);
        assertThat(ContentHasher.gitBlobSha1Hex(content)).isEqualTo("3b18e512dba79e4c8300dd08aeb37f8e728b8dad");
        assertThat(ContentHasher.sha256Hex(content)).hasSize(64);

        SnapshotFileManifestEntry e1 = new SnapshotFileManifestEntry(
                "a.java", 12, ContentHasher.sha256Hex(content), ContentHasher.gitBlobSha1Hex(content),
                "ADDED", null, FileTier.TIER1_AST, "java", null, true, false, false, false, true);
        SnapshotFileManifestEntry e2 = new SnapshotFileManifestEntry(
                "b.java", 12, ContentHasher.sha256Hex(content), ContentHasher.gitBlobSha1Hex(content),
                "ADDED", null, FileTier.TIER1_AST, "java", null, true, false, false, false, true);

        assertThat(ContentHasher.computeManifestSha256(List.of(e1, e2)))
                .isEqualTo(ContentHasher.computeManifestSha256(List.of(e2, e1)));
    }
}
