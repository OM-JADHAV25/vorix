package com.vorix.gitservice.exception.webhook;

import lombok.Getter;

@Getter
public class WebhookOwnershipLostException extends RuntimeException {

    private final String deliveryId;
    private final long fencingToken;

    public WebhookOwnershipLostException(String deliveryId, long fencingToken, String message) {
        super(message);
        this.deliveryId = deliveryId;
        this.fencingToken = fencingToken;
    }
}
