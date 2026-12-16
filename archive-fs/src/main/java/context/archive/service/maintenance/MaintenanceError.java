package context.archive.service.maintenance;

import java.util.UUID;

public record MaintenanceError(UUID objectId, String storageName, String message) {
}
