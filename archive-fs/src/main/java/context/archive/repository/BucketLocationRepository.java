package context.archive.repository;

import context.archive.model.BucketLocationEntity;
import context.archive.model.LocationId;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface BucketLocationRepository extends JpaRepository<BucketLocationEntity, LocationId> {

    List<BucketLocationEntity> findByIdObjectIdOrderByIdStorageNameAsc(UUID bucketId);
}
