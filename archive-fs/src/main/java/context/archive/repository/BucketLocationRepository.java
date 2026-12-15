package context.archive.repository;

import context.archive.model.BucketLocationEntity;
import context.archive.model.LocationId;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface BucketLocationRepository extends JpaRepository<BucketLocationEntity, LocationId> {
}
