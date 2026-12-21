package com.vorix.contextservice.domain.model;

import com.vorix.contextservice.domain.enums.SymbolRelationKind;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;

import java.util.UUID;

public record SymbolRelationRecord(
        UUID relationId,
        UUID fileSnapshotId,
        long projectId,
        UUID sourceSymbolId,
        SymbolRelationKind relationKind,
        String targetSymbolName,
        String targetQualifiedName,
        String targetModulePath,
        int sourceLine
) {
    public SymbolRelationRecord {
        SafeProjectIdValidator.requireValid(projectId);
    }
}
