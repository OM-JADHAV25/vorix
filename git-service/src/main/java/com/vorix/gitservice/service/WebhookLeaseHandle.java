package com.vorix.gitservice.service;

import com.vorix.gitservice.exception.webhook.WebhookOwnershipLostException;
import lombok.Getter;

import java.util.concurrent.atomic.AtomicBoolean;

@Getter
public class WebhookLeaseHandle {

    private final String deliveryId;
    private final long fencingToken;
    private final String ownerInstanceId;
    private final Thread workerThread;
    private final AtomicBoolean ownershipLost = new AtomicBoolean(false);
    private final Object interruptLock = new Object();
    private boolean active = true;

    public WebhookLeaseHandle(
            String deliveryId,
            long fencingToken,
            String ownerInstanceId,
            Thread workerThread
    ) {
        this.deliveryId = deliveryId;
        this.fencingToken = fencingToken;
        this.ownerInstanceId = ownerInstanceId;
        this.workerThread = workerThread;
    }

    public boolean isOwnershipLost() {
        return ownershipLost.get();
    }

    public void deactivate() {
        synchronized (interruptLock) {
            this.active = false;
        }
    }

    public void markOwnershipLostAndInterrupt() {
        synchronized (interruptLock) {
            if (!active) {
                return;
            }
            if (ownershipLost.compareAndSet(false, true) && workerThread != null) {
                workerThread.interrupt();
            }
        }
    }

    public void assertOwnership() {
        if (ownershipLost.get() || Thread.currentThread().isInterrupted()) {
            ownershipLost.set(true);
            throw new WebhookOwnershipLostException(
                    deliveryId,
                    fencingToken,
                    "Webhook lease ownership lost or execution interrupted for deliveryId=" + deliveryId
            );
        }
    }
}
