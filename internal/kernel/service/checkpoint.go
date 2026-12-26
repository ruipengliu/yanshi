package service

import (
	"context"
	"fmt"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 统一检查点：所有写进日志的入口按同一顺序检查——拒绝平台专属内容、去重、
// 规范化、内容安全，再经 session.Store.Update 决定是否开启新 Run、检查准入与配额并追加。每个入口按自己的语义组合下面的步骤；
// 新的入口复用它们，而不是再写一遍。

// rejectPlatformOnly 拒绝客户端提交中只能由平台写入的内容块：可信旁听片段只出现在 attested 的结果中。
func rejectPlatformOnly(input []*v2.ContentBlock) error {
	for _, b := range input {
		if b.GetAttested() != nil {
			return fmt.Errorf("%w: attested segments are platform-only results", ErrInvalid)
		}
	}
	return nil
}

// moderate 在写日志之前做内容安全检查：违规返回 ErrRejected，服务不可用返回 ErrUnavailable，都不写日志。
func (s *Service) moderate(ctx context.Context, req moderation.Request) error {
	v, err := moderation.Check(ctx, s.Moderator, req)
	if err != nil {
		return err
	}
	if v.Block {
		return fmt.Errorf("%w: %s", moderation.ErrRejected, strings.Join(v.Labels, ","))
	}
	return nil
}

// admitRun 是开启新执行之前的准入（admission 为 false 时跳过，如委托：子执行是进行中的父执行的一部分）与配额检查。
func (s *Service) admitRun(ctx context.Context, st *session.State, admission bool) error {
	if admission && s.Admission != nil {
		if err := s.Admission.Admit(ctx, st.Created.GetBusinessLine()); err != nil {
			return err
		}
	}
	return s.CheckQuota(ctx, st, "submit")
}

// CheckClientInput 在传输层解码事件级字段后拒绝定时与重答标记；普通 Submit API 不接收这些字段。
func CheckClientInput(input []*v2.ContentBlock, mark *v2.ScheduleMark, redoOf ...string) error {
	for _, id := range redoOf {
		if id != "" {
			return fmt.Errorf("%w: redo_of is written by the platform", ErrInvalid)
		}
	}
	if mark != nil {
		return fmt.Errorf("%w: schedule mark is written by the platform", ErrInvalid)
	}
	return rejectPlatformOnly(input)
}

// checkInputID 与普通输入共享去重键的边界；空 ID 沿用无去重的既有语义。
func checkInputID(inputID string) error {
	if capname.IsScheduleInput(inputID) {
		return fmt.Errorf("%w: schedule input_id is reserved for the platform", ErrInvalid)
	}
	if len(inputID) > MaxInputIDLen {
		return fmt.Errorf("%w: input_id exceeds %d bytes", ErrInvalid, MaxInputIDLen)
	}
	return nil
}

// newExecutionInput 只在决定开启新执行的那次重算中检查准入和配额。插话在冲突后可能变成新执行。
func (s *Service) newExecutionInput(ctx context.Context, st *session.State, req *v2.InputAccepted, admission bool) (session.Decision, error) {
	if err := s.admitRun(ctx, st, admission); err != nil {
		return session.Decision{}, err
	}
	if req.GetRedoOf() != "" {
		// 补齐所读前缀，旧执行的交互必须与本次重答一起失效。
		if _, err := s.lookupInteraction(ctx, st, ""); err != nil {
			return session.Decision{}, err
		}
	}
	req.ExecId = "exec_" + s.Store.IDs()
	d := session.Decision{Events: []*v2.Event{{Payload: &v2.Event_InputAccepted{InputAccepted: req}}}, Wake: true}
	if admission {
		var err error
		d.Admission, err = s.queueAdmission(st.Created.GetBusinessLine(), st.Created.GetEndUser())
		if err != nil {
			return session.Decision{}, err
		}
	}
	return d, nil
}
