package com.vorix.gitservice.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

@Configuration
public class WebhookSchedulingConfig {

    @Bean(name = "webhookLeaseHeartbeatScheduler")
    public ThreadPoolTaskScheduler webhookLeaseHeartbeatScheduler(WebhookRecoveryProperties properties) {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(properties.getRecovery().getHeartbeatPoolSize());
        scheduler.setThreadNamePrefix("webhook-lease-hb-");
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(10);
        scheduler.initialize();
        return scheduler;
    }

    @Bean(name = "webhookRecoveryTaskScheduler")
    public ThreadPoolTaskScheduler webhookRecoveryTaskScheduler(WebhookRecoveryProperties properties) {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(properties.getRecovery().getRecoveryPoolSize());
        scheduler.setThreadNamePrefix("webhook-recovery-");
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(10);
        scheduler.initialize();
        return scheduler;
    }
}
