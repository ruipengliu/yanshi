package service

import (
	"context"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/spi"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

// checkInputPolicy 在写日志之前调用统一的外部策略 SPI（未配置时放行）。
// CheckInputPolicy 在输入或交互响应落盘前调用统一外部策略评估器。
func (s *Service) CheckInputPolicy(ctx context.Context, st *session.State) error {
	if st == nil || st.Created == nil {
		return nil
	}
	return s.checkInputPolicy(ctx, st.Created.GetBusinessLine(), st.Created.GetEndUser(), st.SessionID)
}

func (s *Service) checkInputPolicy(ctx context.Context, businessLine, endUser, sessionID string) error {
	if s.Policy == nil {
		return nil
	}
	return s.Policy.CheckInput(ctx, businessLine, endUser, sessionID)
}

// admitRun 是开启新执行之前的准入检查（admission 为 false 时跳过，如委托子执行）。
func (s *Service) admitRun(ctx context.Context, st *session.State, admission bool) error {
	if admission && s.Admission != nil {
		req := spipolicy.AdmissionRequest{
			Tenant: spi.TenantContext{
				BusinessLine: st.Created.GetBusinessLine(),
				EndUser:      st.Created.GetEndUser(),
			},
			SessionID: st.SessionID,
		}
		if err := s.Admission.Admit(ctx, req); err != nil {
			var ov *OverloadedError
			if errors.As(err, &ov) {
				return err
			}
			return ErrOverloaded
		}
	}
	return nil
}

// CheckClientInput 在传输层解码事件级字段后拒绝定时与重答标记；普通 Submit API 不接收这些字段。
func CheckClientInput(input []*v1.ContentBlock, mark *v1.ScheduleMark, redoOf ...string) error {
	for _, id := range redoOf {
		if id != "" {
			return fmt.Errorf("%w: redo_of is written by the platform", ErrInvalid)
		}
	}
	if mark != nil {
		return fmt.Errorf("%w: schedule mark is written by the platform", ErrInvalid)
	}
	_ = input
	return nil
}

// checkInputID 与普通输入共享去重键的边界；空 ID 沿用无去重的既有语义。
func checkInputID(inputID string) error {
	return transition.ValidateInputID(inputID)
}

// newExecutionInput 只在决定开启新执行的那次重算中检查准入。插话在冲突后可能变成新执行。
func (s *Service) newExecutionInput(ctx context.Context, st *session.State, req *v1.InputAccepted, admission bool) (session.Decision, error) {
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
	d := session.Decision{Events: []*v1.Event{{Payload: &v1.Event_InputAccepted{InputAccepted: req}}}, Wake: true}
	if admission {
		var err error
		d.Admission, err = s.queueAdmission(st.Created.GetBusinessLine(), st.Created.GetEndUser())
		if err != nil {
			return session.Decision{}, err
		}
	}
	return d, nil
}
