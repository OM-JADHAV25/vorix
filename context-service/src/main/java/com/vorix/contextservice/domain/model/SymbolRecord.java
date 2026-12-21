package com.vorix.contextservice.domain.model;

import com.vorix.contextservice.domain.enums.SymbolKind;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;

import java.util.UUID;

public record SymbolRecord(
        UUID symbolId,
        UUID fileSnapshotId,
        long projectId,
        UUID parentSymbolId,
        SymbolKind symbolKind,
        String symbolName,
        String qualifiedName,
        String signature,
        String visibility,
        boolean exported,
        int startLine,
        int endLine,
        String docSummary
) {
    public SymbolRecord {
        SafeProjectIdValidator.requireValid(projectId);
    }
}
