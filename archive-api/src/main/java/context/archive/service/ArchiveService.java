package context.archive.service;

import context.archive.model.Archive;
import context.archive.model.Bucket;
import context.archive.model.Storage;

import java.util.Iterator;
import java.util.List;
import java.util.UUID;

public interface ArchiveService {
    List<Archive> getArchives();

    List<Storage> getArchiveStorages(UUID archiveId);

    Iterator<Bucket> bucketIterator(UUID archiveId);
}
