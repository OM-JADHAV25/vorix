package com.vorix.contextservice.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.regex.Pattern;

/**
 * Validated, stable, unique logical replica identity for Context Service (AUDIT-01).
 *
 * Every Context Service replica MUST explicitly configure a unique, stable vorix.instance.id
 * (VORIX_INSTANCE_ID) so each replica joins its own Kafka consumer group on
 * vorix.security.key-revocations and independently receives every emergency key revocation.
 *
 * Shared fallbacks (e.g. context-service-1, HOSTNAME/COMPUTERNAME) and random per-restart IDs
 * are strictly forbidden.
 */
@Component("contextInstanceIdentity")
public class ContextInstanceIdentity {

    public static final String REVOCATION_GROUP_PREFIX = "context-service-revocation-";
    private static final Pattern INSTANCE_ID_PATTERN = Pattern.compile("\\A[A-Za-z0-9][A-Za-z0-9._-]{1,62}\\z");

    private final String instanceId;
    private final String revocationConsumerGroupId;

    public ContextInstanceIdentity(@Value("${vorix.instance.id:}") String rawInstanceId) {
        if (!isValidInstanceId(rawInstanceId)) {
            throw new IllegalStateException(
                    "Invalid or missing vorix.instance.id (VORIX_INSTANCE_ID): every Context Service replica "
                            + "must explicitly configure a unique, stable identifier matching ^[A-Za-z0-9][A-Za-z0-9._-]{1,62}$."
            );
        }
        this.instanceId = rawInstanceId;
        this.revocationConsumerGroupId = REVOCATION_GROUP_PREFIX + rawInstanceId;
    }

    public String instanceId() {
        return instanceId;
    }

    public String revocationConsumerGroupId() {
        return revocationConsumerGroupId;
    }

    public static boolean isValidInstanceId(String candidate) {
        return candidate != null && !candidate.isBlank() && INSTANCE_ID_PATTERN.matcher(candidate).matches();
    }
}
