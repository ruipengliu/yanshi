-- xinli 的业务结果归 EndUser 所有；注销只留下不含原标识或内容的删除屏障。
CREATE TABLE xinli_users (
    business_line text NOT NULL,
    end_user_hash text NOT NULL,
    data jsonb NOT NULL DEFAULT '{}'::jsonb,
    deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY (business_line, end_user_hash)
);
