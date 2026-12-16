package context.archive.service.maintenance;

import java.util.List;

public record MaintenanceReport(
        int scanned,
        int updated,
        int deleted,
        int repaired,
        int skipped,
        List<MaintenanceError> errors
) {
    public MaintenanceReport {
        errors = List.copyOf(errors);
    }
}
