package com.vorix.gitservice.service.event;

import com.vorix.gitservice.domain.model.event.VorixEventEnvelope;

public interface AnalysisEventPublisher {

    void publish(VorixEventEnvelope<?> event);

    void publishInCurrentTransaction(VorixEventEnvelope<?> event);
}
