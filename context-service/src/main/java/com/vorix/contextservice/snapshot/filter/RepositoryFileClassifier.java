package com.vorix.contextservice.snapshot.filter;

import com.vorix.contextservice.domain.enums.FileTier;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Classifies repository files into TIER1_AST, TIER2_TEXT, or TIER3_SKIPPED with explicit skip reasons
 * and metadata flags (LFS pointer, hidden file, binary, lockfile, vendored/build, generated/minified).
 * Never executes repository content.
 */
public final class RepositoryFileClassifier {

    public static final String SKIP_LOCKFILE = "LOCKFILE";
    public static final String SKIP_VENDORED_OR_BUILD = "VENDORED_OR_BUILD_DIR";
    public static final String SKIP_GENERATED_OR_MINIFIED = "GENERATED_OR_MINIFIED";
    public static final String SKIP_BINARY = "BINARY";
    public static final String SKIP_GIT_LFS_POINTER = "GIT_LFS_POINTER";
    public static final String SKIP_SYMLINK = "SYMLINK";
    public static final String SKIP_SUBMODULE = "SUBMODULE";
    public static final String SKIP_OVERSIZED = "OVERSIZED";
    public static final String SKIP_LINE_TOO_LONG = "LINE_TOO_LONG";
    public static final String SKIP_NON_UTF8 = "NON_UTF8";

    private static final String LFS_PREFIX = "version https://git-lfs.github.com/spec/v1";

    private static final Set<String> LOCKFILES = Set.of(
            "package-lock.json", "yarn.lock", "pnpm-lock.yaml", "cargo.lock",
            "poetry.lock", "go.sum", "gemfile.lock", "composer.lock", "bun.lockb", "uv.lock"
    );

    private static final Set<String> VENDORED_OR_BUILD_SEGMENTS = Set.of(
            "node_modules", "vendor", "target", "build", "dist", "out",
            ".git", "__pycache__", ".venv", "venv", ".next", ".nuxt", ".gradle", ".mvn"
    );

    private static final Set<String> BINARY_EXTENSIONS = Set.of(
            ".png", ".jpg", ".jpeg", ".gif", ".webp", ".ico", ".bmp", ".svgz",
            ".pdf", ".zip", ".gz", ".tar", ".tgz", ".bz2", ".xz", ".7z", ".rar",
            ".jar", ".war", ".ear", ".class", ".exe", ".dll", ".so", ".dylib", ".o", ".a",
            ".woff", ".woff2", ".ttf", ".otf", ".eot", ".mp4", ".mp3", ".wav", ".mov", ".avi",
            ".sqlite", ".db", ".pyc", ".pyo", ".wasm"
    );

    private static final Map<String, String> TIER1_EXTENSIONS = Map.ofEntries(
            Map.entry(".java", "java"),
            Map.entry(".ts", "typescript"),
            Map.entry(".tsx", "tsx"),
            Map.entry(".js", "javascript"),
            Map.entry(".jsx", "jsx"),
            Map.entry(".mjs", "javascript"),
            Map.entry(".cjs", "javascript"),
            Map.entry(".py", "python"),
            Map.entry(".go", "go")
    );

    private static final Map<String, String> TIER2_EXTENSIONS = Map.ofEntries(
            Map.entry(".sql", "sql"),
            Map.entry(".yml", "yaml"),
            Map.entry(".yaml", "yaml"),
            Map.entry(".json", "json"),
            Map.entry(".xml", "xml"),
            Map.entry(".md", "markdown"),
            Map.entry(".txt", "text"),
            Map.entry(".properties", "properties"),
            Map.entry(".toml", "toml"),
            Map.entry(".ini", "ini"),
            Map.entry(".sh", "shell"),
            Map.entry(".bash", "shell"),
            Map.entry(".ps1", "powershell"),
            Map.entry(".tf", "terraform"),
            Map.entry(".graphql", "graphql"),
            Map.entry(".proto", "protobuf"),
            Map.entry(".html", "html"),
            Map.entry(".css", "css"),
            Map.entry(".scss", "scss"),
            Map.entry(".kt", "kotlin"),
            Map.entry(".rs", "rust"),
            Map.entry(".c", "c"),
            Map.entry(".h", "c"),
            Map.entry(".cpp", "cpp"),
            Map.entry(".cs", "csharp"),
            Map.entry(".rb", "ruby"),
            Map.entry(".php", "php")
    );

    public record FileClassification(
            FileTier tier,
            String language,
            String skipReason,
            boolean gitLfsPointer,
            boolean hiddenFile
    ) {
        public boolean isIndexable() {
            return tier != FileTier.TIER3_SKIPPED;
        }
    }

    private RepositoryFileClassifier() {
    }

    public static FileClassification classifyRegularFile(
            String normalizedRelativePath,
            byte[] content,
            long maxSingleFileBytes,
            int maxLineLengthChars
    ) {
        String lowerPath = normalizedRelativePath.toLowerCase(Locale.ROOT);
        String[] segments = lowerPath.split("/");
        String filename = segments.length > 0 ? segments[segments.length - 1] : lowerPath;
        boolean hidden = isHiddenPath(segments);
        String language = detectLanguage(filename);

        if (content != null && content.length > maxSingleFileBytes) {
            return new FileClassification(FileTier.TIER3_SKIPPED, language, SKIP_OVERSIZED, false, hidden);
        }
        if (isVendoredOrBuildPath(segments)) {
            return new FileClassification(FileTier.TIER3_SKIPPED, language, SKIP_VENDORED_OR_BUILD, false, hidden);
        }
        if (LOCKFILES.contains(filename)) {
            return new FileClassification(FileTier.TIER3_SKIPPED, language, SKIP_LOCKFILE, false, hidden);
        }
        if (isGeneratedOrMinified(filename)) {
            return new FileClassification(FileTier.TIER3_SKIPPED, language, SKIP_GENERATED_OR_MINIFIED, false, hidden);
        }
        if (hasBinaryExtension(filename) || containsNulByte(content)) {
            return new FileClassification(FileTier.TIER3_SKIPPED, "binary", SKIP_BINARY, false, hidden);
        }
        if (isGitLfsPointer(content)) {
            return new FileClassification(FileTier.TIER3_SKIPPED, "lfs-pointer", SKIP_GIT_LFS_POINTER, true, hidden);
        }

        String decoded = decodeStrictUtf8(content);
        if (decoded == null) {
            return new FileClassification(FileTier.TIER3_SKIPPED, "binary", SKIP_NON_UTF8, false, hidden);
        }
        if (exceedsMaxLineLength(decoded, maxLineLengthChars)) {
            return new FileClassification(FileTier.TIER3_SKIPPED, language, SKIP_LINE_TOO_LONG, false, hidden);
        }

        FileTier tier = isTier1Filename(filename) ? FileTier.TIER1_AST : FileTier.TIER2_TEXT;
        return new FileClassification(tier, language, null, false, hidden);
    }

    public static boolean isGitLfsPointer(byte[] content) {
        if (content == null || content.length < LFS_PREFIX.length() || content.length > 1024) {
            return false;
        }
        String text = new String(content, StandardCharsets.UTF_8);
        return text.startsWith(LFS_PREFIX) && text.contains("oid sha256:");
    }

    public static boolean containsNulByte(byte[] content) {
        if (content == null || content.length == 0) {
            return false;
        }
        int limit = Math.min(content.length, 8192);
        for (int i = 0; i < limit; i++) {
            if (content[i] == 0) {
                return true;
            }
        }
        return false;
    }

    public static boolean hasBinaryExtension(String lowerFilename) {
        for (String ext : BINARY_EXTENSIONS) {
            if (lowerFilename.endsWith(ext)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isHiddenPath(String[] segments) {
        for (String seg : segments) {
            if (seg.startsWith(".") && seg.length() > 1) {
                return true;
            }
        }
        return false;
    }

    private static boolean isVendoredOrBuildPath(String[] segments) {
        for (int i = 0; i < segments.length - 1; i++) {
            if (VENDORED_OR_BUILD_SEGMENTS.contains(segments[i])) {
                return true;
            }
        }
        return false;
    }

    private static boolean isGeneratedOrMinified(String lowerFilename) {
        return lowerFilename.endsWith(".min.js")
                || lowerFilename.endsWith(".min.css")
                || lowerFilename.endsWith(".bundle.js")
                || lowerFilename.endsWith(".map")
                || lowerFilename.endsWith(".pb.go")
                || lowerFilename.contains(".generated.");
    }

    private static boolean isTier1Filename(String lowerFilename) {
        for (String ext : TIER1_EXTENSIONS.keySet()) {
            if (lowerFilename.endsWith(ext)) {
                return true;
            }
        }
        return false;
    }

    private static String detectLanguage(String lowerFilename) {
        if ("dockerfile".equals(lowerFilename) || lowerFilename.startsWith("dockerfile.")) {
            return "dockerfile";
        }
        if ("makefile".equals(lowerFilename)) {
            return "makefile";
        }
        for (Map.Entry<String, String> entry : TIER1_EXTENSIONS.entrySet()) {
            if (lowerFilename.endsWith(entry.getKey())) {
                return entry.getValue();
            }
        }
        for (Map.Entry<String, String> entry : TIER2_EXTENSIONS.entrySet()) {
            if (lowerFilename.endsWith(entry.getKey())) {
                return entry.getValue();
            }
        }
        return "text";
    }

    private static String decodeStrictUtf8(byte[] content) {
        if (content == null || content.length == 0) {
            return "";
        }
        CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            return decoder.decode(ByteBuffer.wrap(content)).toString();
        } catch (CharacterCodingException ex) {
            return null;
        }
    }

    private static boolean exceedsMaxLineLength(String text, int maxLineLength) {
        if (maxLineLength <= 0 || text.isEmpty()) {
            return false;
        }
        int current = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\n' || c == '\r') {
                current = 0;
            } else {
                current++;
                if (current > maxLineLength) {
                    return true;
                }
            }
        }
        return false;
    }
}
