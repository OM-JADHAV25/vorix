package com.vorix.contextservice.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class ContextPropertiesBindingTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(TestConfig.class);

    @Configuration
    @EnableConfigurationProperties(ContextProperties.class)
    static class TestConfig {
    }

    @Test
    void shouldBindDefaultContextProperties() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(ContextProperties.class);
            ContextProperties props = context.getBean(ContextProperties.class);
            assertThat(props.getVector().getDefaultDimensions()).isEqualTo((short) 1024);
            assertThat(props.getWorkers().getConcurrency()).isEqualTo(4);
            assertThat(props.getJobs().getLeaseDuration()).isEqualTo(Duration.ofSeconds(90));
            assertThat(props.getJobs().getHeartbeatInterval()).isEqualTo(Duration.ofSeconds(25));
            assertThat(props.getJobs().getMaxAttempts()).isEqualTo(5);
            assertThat(props.getOutbox().isRelayEnabled()).isFalse();
        });
    }

    @Test
    void shouldRejectInvalidBounds() {
        contextRunner
                .withPropertyValues(
                        "vorix.context.vector.default-dimensions=0",
                        "vorix.context.workers.concurrency=0"
                )
                .run(context -> assertThat(context).hasFailed());
    }
}
