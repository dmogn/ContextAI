package context.archive.service;

import context.archive.model.Bucket;
import context.archive.model.Media;
import org.springframework.data.util.Pair;

import java.util.Iterator;
import java.util.Optional;
import java.util.UUID;

public interface MediaService {

    Optional<Media> findById(UUID id);

    void saveContent(Media media, byte[] bytes);

    void updateMetadata(Media media);

    byte[] getContent(UUID id);

    Iterator<Pair<Media, byte[]>> bucketIteratorInNaturalOrder(Bucket bucket);
}
