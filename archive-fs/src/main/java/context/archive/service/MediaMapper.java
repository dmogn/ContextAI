package context.archive.service;

import context.archive.model.Media;
import context.archive.model.MediaEntity;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
public class MediaMapper {

    public MediaEntity toEntity(UUID archiveId, Media media) {
        MediaEntity entity = new MediaEntity();
        entity.setId(media.getId());
        entity.setArchiveId(archiveId);
        entity.setType(media.getType());
        entity.setLength(media.getLength());
        entity.setChecksum(media.getChecksum());
        entity.setOriginalSourceType(media.getOriginalSourceType());
        entity.setOriginalSourcePath(media.getOriginalSourcePath());
        entity.setOriginalId(media.getOriginalId());
        entity.setBodyText(media.getBodyText());
        entity.setCreatedAt(media.getCreatedAt());
        return entity;
    }

    public Media toMedia(MediaEntity entity) {
        return Media.builder()
                .id(entity.getId())
                .type(entity.getType())
                .length(entity.getLength())
                .checksum(entity.getChecksum())
                .originalSourceType(entity.getOriginalSourceType())
                .originalSourcePath(entity.getOriginalSourcePath())
                .originalId(entity.getOriginalId())
                .bodyText(entity.getBodyText())
                .createdAt(entity.getCreatedAt())
                .build();
    }

    public void updateMetadata(MediaEntity entity, Media media) {
        entity.setType(media.getType());
        entity.setOriginalSourceType(media.getOriginalSourceType());
        entity.setOriginalSourcePath(media.getOriginalSourcePath());
        entity.setOriginalId(media.getOriginalId());
    }
}
