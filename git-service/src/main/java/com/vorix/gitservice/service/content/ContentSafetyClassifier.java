package com.vorix.gitservice.service.content;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Set;

public final class ContentSafetyClassifier {

    private static final String LFS_PREFIX = "version https://git-lfs.github.com/spec/v1";
    private static final Set<String> BINARY_EXTENSIONS = Set.of(
            ".png", ".jpg", ".jpeg", ".gif", ".webp", ".ico", ".pdf", ".zip", ".gz", ".tar",
            ".jar", ".war", ".class", ".exe", ".dll", ".so", ".dylib", ".woff", ".woff2", ".ttf", ".mp4", ".mp3"
    );

    private ContentSafetyClassifier() {
    }

    public static boolean isBinary(byte[] content) {
        if (content == null || content.length == 0) {
            return false;
        }
        int checkLen = Math.min(content.length, 8192);
        for (int i = 0; i < checkLen; i++) {
            if (content[i] == 0) {
                return true;
            }
        }
        return false;
    }

    public static boolean hasBinaryExtension(String path) {
        if (path == null) {
            return false;
        }
        String lower = path.toLowerCase(Locale.ROOT);
        for (String ext : BINARY_EXTENSIONS) {
            if (lower.endsWith(ext)) {
                return true;
            }
        }
        return false;
    }

    public static boolean isGitLfsPointer(byte[] content) {
        if (content == null || content.length < LFS_PREFIX.length() || content.length > 1024) {
            return false;
        }
        String text = new String(content, StandardCharsets.UTF_8);
        return text.startsWith(LFS_PREFIX) && text.contains("oid sha256:");
    }
}
