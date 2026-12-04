package com.vorix.gitservice.service;

public final class WebhookExecutionContext {

    private static final ThreadLocal<WebhookLeaseHandle> CURRENT = new ThreadLocal<>();

    private WebhookExecutionContext() {
    }

    public static void bind(WebhookLeaseHandle handle) {
        CURRENT.set(handle);
    }

    public static WebhookLeaseHandle current() {
        return CURRENT.get();
    }

    public static void checkOwnership() {
        WebhookLeaseHandle handle = CURRENT.get();
        if (handle != null) {
            handle.assertOwnership();
        }
    }

    public static void clear() {
        CURRENT.remove();
    }
}
