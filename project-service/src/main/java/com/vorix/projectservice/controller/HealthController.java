package com.vorix.projectservice.controller;

import com.vorix.projectservice.dto.common.ApiResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
public class HealthController {

    @GetMapping("/health")
    public ApiResponse<Map<String, String>> health() {
        return ApiResponse.success(
                "Service is running",
                Map.of("service", "vorix-project-service")
        );
    }
}