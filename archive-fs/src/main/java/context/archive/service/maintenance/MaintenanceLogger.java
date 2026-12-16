package context.archive.service.maintenance;

import context.archive.model.MaintenanceLogEntity;
import context.archive.model.MaintenanceOperation;
import context.archive.model.MaintenanceStatus;
import context.archive.repository.MaintenanceLogRepository;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.UUID;

import static org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW;

@Component
public class MaintenanceLogger {

    private final MaintenanceLogRepository repository;
    private final PlatformTransactionManager transactionManager;
    private final Clock clock;

    public MaintenanceLogger(MaintenanceLogRepository repository, PlatformTransactionManager transactionManager,
                             Clock clock) {
        this.repository = repository;
        this.transactionManager = transactionManager;
        this.clock = clock;
    }

    public UUID start(UUID archiveId, MaintenanceOperation operation) {
        return independentTransaction().execute(status -> {
            MaintenanceLogEntity entity = new MaintenanceLogEntity();
            entity.setId(UUID.randomUUID());
            entity.setArchiveId(archiveId);
            entity.setOperation(operation);
            entity.setStatus(MaintenanceStatus.RUNNING);
            entity.setStartedAt(LocalDateTime.now(clock));
            return repository.save(entity).getId();
        });
    }

    public void finish(UUID logId, MaintenanceReport report) {
        independentTransaction().executeWithoutResult(status -> {
            MaintenanceLogEntity entity = repository.findById(logId)
                    .orElseThrow(() -> new IllegalStateException("Maintenance log not found: " + logId));
            entity.setStatus(report.errors().isEmpty() ? MaintenanceStatus.SUCCEEDED : MaintenanceStatus.FAILED);
            entity.setFinishedAt(LocalDateTime.now(clock));
            entity.setReport(report.toString());
            repository.save(entity);
        });
    }

    private TransactionTemplate independentTransaction() {
        TransactionTemplate transaction = new TransactionTemplate(transactionManager);
        transaction.setPropagationBehavior(PROPAGATION_REQUIRES_NEW);
        return transaction;
    }
}
