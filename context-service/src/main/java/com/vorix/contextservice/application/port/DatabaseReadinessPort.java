package com.vorix.contextservice.application.port;

import com.vorix.contextservice.application.model.DatabaseExtensionsStatus;

public interface DatabaseReadinessPort {

    DatabaseExtensionsStatus inspectDatabaseExtensions();
}
