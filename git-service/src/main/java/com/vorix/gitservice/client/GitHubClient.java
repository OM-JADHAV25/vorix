package com.vorix.gitservice.client;

import org.jspecify.annotations.Nullable;

public interface GitHubClient {

    <T> @Nullable T get(
            String uri,
            String accessToken,
            Class<T> responseType
    );

    <T, R> @Nullable R post(
            String uri,
            String accessToken,
            T request,
            Class<R> responseType
    );

    <T, R> @Nullable R patch(
            String uri,
            String accessToken,
            T request,
            Class<R> responseType
    );

    void delete(
            String uri,
            String accessToken
    );

    <R> @Nullable R postWithJwt(
            String uri,
            String jwt,
            Class<R> responseType
    );
}