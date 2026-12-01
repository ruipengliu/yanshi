-- 候选和工具读取审计与旧网关的最终召回索引分别写入，均随 Memory 删除。
CREATE TABLE memory_internal_access (
    memory_id   text        NOT NULL REFERENCES memories (id) ON DELETE CASCADE,
    owner_line  text        NOT NULL,
    end_user    text        NOT NULL,
    reader_line text        NOT NULL,
    session_id  text        NOT NULL,
    run_id      text        NOT NULL,
    at          timestamptz NOT NULL
);
CREATE INDEX memory_internal_access_owner ON memory_internal_access (end_user, owner_line, at DESC);
CREATE INDEX memory_internal_access_memory ON memory_internal_access (memory_id);
