package com.vorix.contextservice.job;

import lombok.Getter;

import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Live lease-ownership and cooperative cancellation handle held by a worker thread during job execution (AUDIT-03).
 *
 * Important distributed-systems contract:
 * - Thread.interrupt() is best-effort cooperative signaling and does NOT guarantee immediate termination
 *   of non-interruptible I/O, native JNI (e.g. Tree-sitter), or code that catches InterruptedException.
 * - Processors (C4-C7) MUST:
 *   1. Register stream/parser/HTTP abort hooks via onCancellation(Runnable).
 *   2. Call assertLiveDatabaseOwnership() (and verifyLiveAuthority() before protected repository ops)
 *      before starting each new stage or external side effect.
 *   3. Perform all worker-owned DB mutations using the job's fencingToken inside fenced transactions.
 */
@Getter
public class JobLeaseHandle {

    public enum CancellationReason {
        NONE,
        LEASE_RENEWAL_REJECTED,
        MAX_DURATION_EXCEEDED,
        LIFECYCLE_OR_AUTHORITY_REVOKED,
        DATABASE_OWNERSHIP_LOST,
        ENGINE_SHUTDOWN
    }

    private final UUID jobId;
    private final long fencingToken;
    private final String ownerInstanceId;
    private final Thread workerThread;
    private final BooleanSupplier databaseOwnershipVerifier;
    private final Runnable liveAuthorityVerifier;

    private final AtomicBoolean ownershipLost = new AtomicBoolean(false);
    private final AtomicReference<CancellationReason> cancellationReason =
            new AtomicReference<>(CancellationReason.NONE);
    private final List<Runnable> cancellationCallbacks = new CopyOnWriteArrayList<>();
    private final Object interruptLock = new Object();
    private boolean active = true;

    public JobLeaseHandle(UUID jobId, long fencingToken, String ownerInstanceId, Thread workerThread) {
        this(jobId, fencingToken, ownerInstanceId, workerThread, null, null);
    }

    public JobLeaseHandle(
            UUID jobId,
            long fencingToken,
            String ownerInstanceId,
            Thread workerThread,
            BooleanSupplier databaseOwnershipVerifier,
            Runnable liveAuthorityVerifier
    ) {
        this.jobId = jobId;
        this.fencingToken = fencingToken;
        this.ownerInstanceId = ownerInstanceId;
        this.workerThread = workerThread;
        this.databaseOwnershipVerifier = databaseOwnershipVerifier;
        this.liveAuthorityVerifier = liveAuthorityVerifier;
    }

    public boolean isOwnershipLost() {
        return ownershipLost.get();
    }

    public CancellationReason getCancellationReason() {
        return cancellationReason.get();
    }

    /**
     * Registers a cancellation callback (e.g., closing an HTTP download stream or setting a native
     * parser cancel flag) invoked immediately when ownership is lost, or right away if already lost.
     */
    public void onCancellation(Runnable callback) {
        Objects.requireNonNull(callback, "Cancellation callback must not be null");
        if (ownershipLost.get()) {
            invokeCallbackSafely(callback);
            return;
        }
        cancellationCallbacks.add(callback);
        if (ownershipLost.get() && cancellationCallbacks.remove(callback)) {
            invokeCallbackSafely(callback);
        }
    }

    public void deactivate() {
        synchronized (interruptLock) {
            this.active = false;
        }
        cancellationCallbacks.clear();
    }

    public void markOwnershipLostAndInterrupt() {
        markOwnershipLostAndInterrupt(CancellationReason.LEASE_RENEWAL_REJECTED);
    }

    public void markOwnershipLostAndInterrupt(CancellationReason reason) {
        CancellationReason effective = reason != null ? reason : CancellationReason.LEASE_RENEWAL_REJECTED;
        cancellationReason.compareAndSet(CancellationReason.NONE, effective);
        boolean newlyLost = ownershipLost.compareAndSet(false, true);
        if (newlyLost) {
            for (Runnable callback : cancellationCallbacks) {
                invokeCallbackSafely(callback);
            }
            cancellationCallbacks.clear();
        }
        synchronized (interruptLock) {
            if (!active) {
                return;
            }
            if (newlyLost && workerThread != null) {
                workerThread.interrupt();
            }
        }
    }

    /**
     * Fast in-memory ownership check. Does not query PostgreSQL.
     */
    public void assertOwnership() {
        if (ownershipLost.get() || Thread.currentThread().isInterrupted()) {
            cancellationReason.compareAndSet(CancellationReason.NONE, CancellationReason.LEASE_RENEWAL_REJECTED);
            ownershipLost.set(true);
            throw new JobLeaseLostException(
                    jobId, fencingToken,
                    "Indexing job lease ownership lost or interrupted for jobId=" + jobId
                            + " reason=" + cancellationReason.get()
            );
        }
    }

    /**
     * Authoritative PostgreSQL ownership check: catches lease expiry, cancellation, or fencing
     * advancement that occurred between heartbeat ticks or when Thread.interrupt() was swallowed.
     */
    public void assertLiveDatabaseOwnership() {
        assertOwnership();
        if (databaseOwnershipVerifier != null && !databaseOwnershipVerifier.getAsBoolean()) {
            markOwnershipLostAndInterrupt(CancellationReason.DATABASE_OWNERSHIP_LOST);
            throw new JobLeaseLostException(
                    jobId, fencingToken,
                    "PostgreSQL lease ownership verification failed for jobId=" + jobId
                            + " fencingToken=" + fencingToken
            );
        }
    }

    /**
     * Verifies both live PostgreSQL lease ownership and current project/repository authority
     * before a long-running processor initiates a protected repository operation or activation.
     */
    public void verifyLiveAuthority() {
        assertLiveDatabaseOwnership();
        if (liveAuthorityVerifier != null) {
            liveAuthorityVerifier.run();
        }
    }

    private static void invokeCallbackSafely(Runnable callback) {
        try {
            callback.run();
        } catch (Throwable ignored) {
            // Never let a callback failure block interruption or remaining callbacks
        }
    }
}
