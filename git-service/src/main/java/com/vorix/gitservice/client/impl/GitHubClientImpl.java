package com.vorix.gitservice.client.impl;

import com.vorix.gitservice.client.GitHubClient;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.Objects;

@Component
@RequiredArgsConstructor
public class GitHubClientImpl implements GitHubClient {

    private final RestClient gitHubRestClient;

    @Override
    public <T> @Nullable T get(
            String uri,
            String accessToken,
            Class<T> responseType
    ) {

        return gitHubRestClient.method(HttpMethod.GET)
                .uri(uri)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken)
                .retrieve()
                .body(responseType);
    }

    @Override
    public <T, R> @Nullable R post(
            String uri,
            String accessToken,
            T request,
            Class<R> responseType
    ) {

        return gitHubRestClient.post()
                .uri(uri)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken)
                .body(Objects.requireNonNull(request, "request must not be null"))
                .retrieve()
                .body(responseType);
    }

    @Override
    public <T, R> @Nullable R patch(
            String uri,
            String accessToken,
            T request,
            Class<R> responseType
    ) {

        return gitHubRestClient.patch()
                .uri(uri)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken)
                .body(Objects.requireNonNull(request, "request must not be null"))
                .retrieve()
                .body(responseType);
    }

    @Override
    public void delete(
            String uri,
            String accessToken
    ) {

        gitHubRestClient.method(HttpMethod.DELETE)
                .uri(uri)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken)
                .retrieve()
                .toBodilessEntity();
    }

    @Override
    public <R> @Nullable R postWithJwt(
            String uri,
            String jwt,
            Class<R> responseType
    ) {

        return gitHubRestClient.post()
                .uri(uri)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwt)
                .retrieve()
                .body(responseType);
    }
}