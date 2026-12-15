package context.archive.repository;

import context.archive.model.BucketEntity;
import context.archive.model.BucketState;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface BucketRepository extends JpaRepository<BucketEntity, UUID> {

    Optional<BucketEntity> findFirstByArchiveIdAndState(UUID archiveId, BucketState state);

    List<BucketEntity> findByState(BucketState state);

    List<BucketEntity> findByArchiveIdOrderById(UUID archiveId);
}
