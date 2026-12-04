package com.vorix.gitservice;

import com.vorix.gitservice.config.GitHubAppProperties;
import com.vorix.gitservice.config.KafkaTopicProperties;
import com.vorix.gitservice.config.WebhookRecoveryProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties({
        GitHubAppProperties.class,
        KafkaTopicProperties.class,
        WebhookRecoveryProperties.class
})
public class GitServiceApplication {

	public static void main(String[] args) {
		SpringApplication.run(GitServiceApplication.class, args);
	}

}
