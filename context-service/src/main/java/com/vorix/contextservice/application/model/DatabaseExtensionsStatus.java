package com.vorix.contextservice.application.model;

public record DatabaseExtensionsStatus(
        int serverVersionNum,
        String vectorVersion,
        boolean pgTrgmInstalled,
        boolean pgCryptoInstalled
) {
    public boolean isPostgres16OrHigher() {
        return serverVersionNum >= 160000;
    }

    public boolean isVector080OrHigher() {
        if (vectorVersion == null || vectorVersion.isBlank()) {
            return false;
        }
        String numeric = vectorVersion.replaceAll("[^0-9.].*$", "");
        String[] parts = numeric.split("\\.");
        int major = parts.length > 0 && !parts[0].isEmpty() ? Integer.parseInt(parts[0]) : 0;
        int minor = parts.length > 1 && !parts[1].isEmpty() ? Integer.parseInt(parts[1]) : 0;
        return major > 0 || minor >= 8;
    }

    public boolean isReady() {
        return isPostgres16OrHigher() && isVector080OrHigher() && pgTrgmInstalled && pgCryptoInstalled;
    }
}
