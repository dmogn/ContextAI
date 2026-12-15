package context.archive.service;

import context.archive.model.Bucket;
import context.archive.model.Media;
import org.springframework.data.util.Pair;

import java.util.Iterator;
import java.util.Optional;
import java.util.UUID;

public interface MediaService {

    Optional<Media> findById(UUID mediaId);

    void saveContent(UUID archiveId, Media media, byte[] bytes);

    void updateMetadata(Media media);

    byte[] getContent(UUID mediaId);

    Iterator<Pair<Media, byte[]>> mediaIteratorInNaturalOrder(Bucket bucket);

    Optional<Bucket> getMediaChannel(Media media);

    Optional<Bucket> getBucketMetadata(UUID bucketId);
}
