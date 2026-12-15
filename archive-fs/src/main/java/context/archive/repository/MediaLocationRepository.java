package context.archive.repository;

import context.archive.model.LocationId;
import context.archive.model.MediaLocationEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface MediaLocationRepository extends JpaRepository<MediaLocationEntity, LocationId> {

    List<MediaLocationEntity> findByIdObjectIdOrderByIdStorageNameAsc(UUID objectId);
}
