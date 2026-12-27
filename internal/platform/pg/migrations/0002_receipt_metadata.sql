-- 历史回执无法证明原始元数据，不能把它们当作已经确认的空元数据。
ALTER TABLE effect_receipts
    ADD COLUMN metadata_sha256 text NOT NULL DEFAULT 'unknown'
    CHECK (metadata_sha256 IN ('unknown', '') OR metadata_sha256 ~ '^[0-9a-f]{64}$');

-- 本地输出等不带证据元数据的回执使用空串。
ALTER TABLE effect_receipts ALTER COLUMN metadata_sha256 SET DEFAULT '';
