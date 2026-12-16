package context.archive.service.maintenance;

public record InventoryOptions(
        boolean openArchives,
        boolean verifyContent,
        boolean verifyChecksums,
        boolean deleteOrphans,
        boolean repairMissingReplicas
) {
}
