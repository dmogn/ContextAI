CREATE TABLE bucket (
    id UUID PRIMARY KEY,
    archive_id UUID NOT NULL,
    state VARCHAR(16) NOT NULL,
    media_count BIGINT NOT NULL,
    size BIGINT NOT NULL,
    created_at TIMESTAMP NOT NULL,
    last_write_at TIMESTAMP NOT NULL,
    sealed_at TIMESTAMP
);

CREATE TABLE media (
    id UUID PRIMARY KEY,
    archive_id UUID NOT NULL,
    type VARCHAR(32) NOT NULL,
    length BIGINT NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    original_source_type VARCHAR(255),
    original_source_path TEXT,
    original_id VARCHAR(255),
    body_text TEXT,
    storage_mode VARCHAR(16) NOT NULL,
    bucket_id UUID,
    created_at TIMESTAMP NOT NULL,
    search_text TEXT,
    embedding BYTEA,
    CONSTRAINT fk_media_bucket FOREIGN KEY (bucket_id) REFERENCES bucket(id)
);

CREATE TABLE media_location (
    object_id UUID NOT NULL,
    storage_name VARCHAR(255) NOT NULL,
    archive_id UUID NOT NULL,
    file_path TEXT NOT NULL,
    state VARCHAR(16) NOT NULL,
    last_checked_at TIMESTAMP NOT NULL,
    PRIMARY KEY (object_id, storage_name),
    CONSTRAINT fk_media_location_media FOREIGN KEY (object_id) REFERENCES media(id)
);

CREATE TABLE bucket_location (
    object_id UUID NOT NULL,
    storage_name VARCHAR(255) NOT NULL,
    archive_id UUID NOT NULL,
    file_path TEXT NOT NULL,
    state VARCHAR(16) NOT NULL,
    last_checked_at TIMESTAMP NOT NULL,
    PRIMARY KEY (object_id, storage_name),
    CONSTRAINT fk_bucket_location_bucket FOREIGN KEY (object_id) REFERENCES bucket(id)
);

CREATE TABLE maintenance_log (
    id UUID PRIMARY KEY,
    archive_id UUID NOT NULL,
    operation VARCHAR(32) NOT NULL,
    status VARCHAR(16) NOT NULL,
    started_at TIMESTAMP NOT NULL,
    finished_at TIMESTAMP,
    report TEXT
);

CREATE INDEX idx_media_archive_id_id ON media (archive_id, id);
CREATE INDEX idx_media_bucket_id ON media (bucket_id);
