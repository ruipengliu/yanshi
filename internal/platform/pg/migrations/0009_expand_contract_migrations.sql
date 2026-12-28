-- 支持 Expand/Contract 零停机滚动升级：为 schema_migrations 记录每个迁移向前兼容的最低运行版本。
-- 默认值 0 表示不向前兼容旧版本（Fail-Closed）；仅当额外已应用的连续迁移显式声明
-- min_compatible_version <= 当前程序最高版本时，旧版本只读/就绪检查（pg.Pending）才允许继续服务。
ALTER TABLE schema_migrations
    ADD COLUMN IF NOT EXISTS min_compatible_version int NOT NULL DEFAULT 0;
