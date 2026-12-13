package context.archive.service;

import context.archive.config.ArchiveConfig;
import context.archive.model.Archive;
import context.archive.model.Bucket;
import context.archive.model.Storage;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.Iterator;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class FSArchiveServiceImpl implements ArchiveService {

    private final ArchiveConfig archiveConfig;

    @Override
    public List<Archive> getArchives() {
        return List.of();
    }

    @Override
    public List<Storage> getArchiveStorages(UUID archiveId) {
        return List.of();
    }

    @Override
    public Iterator<Bucket> bucketIterator(UUID archiveId) {
        throw new IllegalStateException("Not yet implemented");
    }
}
