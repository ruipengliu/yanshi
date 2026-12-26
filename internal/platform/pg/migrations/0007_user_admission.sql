-- 标记由网关从已认证的会话归属派生。只跟随开启用户准入时接收的工作，真正停放时清除。
ALTER TABLE work_items ADD COLUMN admission_user bytea CHECK (octet_length(admission_user) = 32);
CREATE INDEX work_items_admission_user ON work_items (admission_user, priority, business_line)
    WHERE admission_user IS NOT NULL;
