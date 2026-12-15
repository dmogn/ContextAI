package context.archive.repository;

import context.archive.model.LocationId;
import context.archive.model.MediaLocationEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface MediaLocationRepository extends JpaRepository<MediaLocationEntity, LocationId> {
}
