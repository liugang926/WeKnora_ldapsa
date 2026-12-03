-- Kept separately from source configuration: token rotation must not change
-- the source revision, invalidate a run lease, or overwrite an admin edit.
CREATE TABLE dingtalk_media_grants (
    source_id VARCHAR(36) PRIMARY KEY REFERENCES data_sources(id) ON DELETE CASCADE,
    sealed TEXT NOT NULL
);
