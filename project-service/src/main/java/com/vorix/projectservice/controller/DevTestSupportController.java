package com.vorix.projectservice.controller;

import com.vorix.projectservice.dto.common.ApiResponse;
import com.vorix.projectservice.dto.request.CreateProjectRequest;
import com.vorix.projectservice.exception.ResourceNotFoundException;
import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@Profile({"dev", "test"})
@RestController
public class DevTestSupportController {

    @GetMapping("/error-test")
    public void errorTest() {
        throw new ResourceNotFoundException("Project not found");
    }

    @PostMapping("/validate-test")
    public ApiResponse<String> validateTest(@Valid @RequestBody CreateProjectRequest request) {
        return ApiResponse.success("Validation successful", request.projectName());
    }
}
