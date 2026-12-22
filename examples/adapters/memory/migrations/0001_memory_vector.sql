-- 业务侧向量记忆适配器自有表结构（独立于纯 L0 yanshi-kernel 数据库）。
-- pgvector 扩展仅在启用向量记忆适配器的业务库中安装，L0 内核无需 pgvector。
CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;

CREATE TABLE biz_memories (
    id              text        PRIMARY KEY,
    business_line   text        NOT NULL,
    end_user        text        NOT NULL,
    scope           text        NOT NULL,
    consent_kind    text        NOT NULL DEFAULT '',
    content         text        NOT NULL,
    embedding       public.vector,
    created_at      timestamptz NOT NULL,
    deleted_at      timestamptz
);
CREATE INDEX biz_memories_owner ON biz_memories (end_user, business_line, created_at DESC);
