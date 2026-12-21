package com.vorix.contextservice.application.service;

import com.vorix.contextservice.application.model.DatabaseExtensionsStatus;
import com.vorix.contextservice.application.port.DatabaseReadinessPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ContextFoundationReadinessService {

    private final DatabaseReadinessPort databaseReadinessPort;

    public DatabaseExtensionsStatus inspectDatabaseReadiness() {
        return databaseReadinessPort.inspectDatabaseExtensions();
    }
}
