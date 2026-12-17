package com.vorix.gitservice;

import com.vorix.gitservice.integration.PostgresTestSupport;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest
@ActiveProfiles("test")
class GitServiceApplicationTests extends PostgresTestSupport {

	@Test
	void contextLoads() {
	}

}
