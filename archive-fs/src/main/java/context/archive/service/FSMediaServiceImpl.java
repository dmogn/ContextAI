package context.archive.service;

import context.archive.config.ArchiveConfig;
import context.archive.model.Bucket;
import context.archive.model.Media;
import context.archive.repository.MediaRepository;
import context.archive.service.io.StorageService;
import lombok.RequiredArgsConstructor;
import org.springframework.data.util.Pair;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class FSMediaServiceImpl implements MediaService {

    private final ArchiveConfig archiveConfig;
    private final MediaRepository mediaRepository;
    private final ArrayList<StorageService> storageServices = new ArrayList<>();

    @Override
    public Optional<Media> findById(UUID mediaId) {
        //TODO
        //return mediaRepository.findById(id);
        throw new IllegalStateException("Not yet implemented");
    }

    @Override
    public void saveContent(UUID archiveId, Media media, byte[] bytes) {
        if (archiveId == null || media == null || bytes == null) {
            throw new IllegalArgumentException("Archive id, media and bytes cannot be null");
        }

        // Update media metadata in repository
        //TODO: convert to entity
        //mediaRepository.save(media);

        // Save to all configured storage services
        for (StorageService storageService : storageServices) {
            //storageService.save(media.getId(), bytes);
        }

    }

    @Override
    public void updateMetadata(Media media) {
        //TODO
        throw new IllegalStateException("Not yet implemented");
    }

    @Override
    public byte[] getContent(UUID mediaId) {
        //TODO
        throw new IllegalStateException("Not yet implemented");
    }

    @Override
    public Optional<Bucket> getMediaChannel(Media media) {
        //TODO
        throw new IllegalStateException("Not yet implemented");
    }

    @Override
    public Optional<Bucket> getBucketMetadata(UUID bucketId) {
        return Optional.empty();
    }

    @Override
    public Iterator<Pair<Media, byte[]>> mediaIteratorInNaturalOrder(Bucket bucket) {
        return new FSBucketNOIterator(bucket, mediaRepository);
    }
}
