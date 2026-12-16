ALTER TABLE bucket_location
    ADD COLUMN physical_entry_count BIGINT NOT NULL DEFAULT 0;
