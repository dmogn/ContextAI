package context.archive.repository;

import context.archive.model.MediaEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface MediaRepository extends JpaRepository<MediaEntity, UUID> {

    List<MediaEntity> findByBucketIdOrderById(UUID bucketId);
}
