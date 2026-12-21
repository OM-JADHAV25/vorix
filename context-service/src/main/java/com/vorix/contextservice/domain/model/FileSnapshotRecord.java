package com.vorix.contextservice.domain.model;

import com.vorix.contextservice.domain.enums.FileTier;
import com.vorix.contextservice.domain.enums.ParseStatus;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.domain.validation.ShaHexValidator;

import java.util.UUID;

public record FileSnapshotRecord(
        UUID fileSnapshotId,
        long projectId,
        UUID repositoryId,
        String filePath,
        String blobSha,
        String rawFileSha256,
        String language,
        FileTier tier,
        String skipReason,
        ParseStatus parseStatus,
        String parserVersion,
        long sizeBytes,
        int lineCount
) {
    public FileSnapshotRecord {
        SafeProjectIdValidator.requireValid(projectId);
        ShaHexValidator.requireSha1Hex40(blobSha, "blobSha");
        ShaHexValidator.requireSha256Hex64(rawFileSha256, "rawFileSha256");
    }
}
