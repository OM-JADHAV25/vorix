package com.vorix.projectservice;

import com.vorix.projectservice.integration.PostgresTestSupport;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest
@ActiveProfiles("test")
class VorixProjectServiceApplicationTests extends PostgresTestSupport {

	@Test
	void contextLoads() {
	}

}
