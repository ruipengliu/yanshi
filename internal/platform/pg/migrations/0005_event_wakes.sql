-- dirty 为真时，记录本次租期内唤醒对应的最大事件序号。只要混有普通入队，
-- 序号就保持为空，归还时必须再给一次领取机会。已有的未处理唤醒按普通入队处理。
ALTER TABLE work_items ADD COLUMN wake_seq bigint CHECK (wake_seq > 0);
