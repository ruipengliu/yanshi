package service

import (
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
)

func TestExecutionSourceRunOpenMatchesTransitionAndProtectsParent(t *testing.T) {
	newState := func() *session.State {
		return &session.State{
			SessionID:       "ses_1",
			SupersededExecs: map[string]bool{},
		}
	}

	cases := []struct {
		name           string
		closed         bool
		superseded     []string
		exec           *session.Execution
		wantTransition bool
		wantService    bool
	}{
		{
			name:           "running_open",
			exec:           &session.Execution{ExecID: "e1", Status: session.ExecutionRunning, Active: true},
			wantTransition: true,
			wantService:    true,
		},
		{
			name:           "done_still_open_for_pending_delivery",
			exec:           &session.Execution{ExecID: "e1", Status: session.ExecutionDone, Active: false},
			wantTransition: true,
			wantService:    true,
		},
		{
			name:           "self_superseded_blocked",
			superseded:     []string{"e1"},
			exec:           &session.Execution{ExecID: "e1", Status: session.ExecutionDone},
			wantTransition: false,
			wantService:    false,
		},
		{
			name:           "parent_superseded_child_running_blocked",
			superseded:     []string{"parent_1"},
			exec:           &session.Execution{ExecID: "child_1", ParentExecID: "parent_1", Status: session.ExecutionRunning, Active: true},
			wantTransition: false,
			wantService:    false,
		},
		{
			name:           "parent_superseded_child_done_blocked",
			superseded:     []string{"parent_1"},
			exec:           &session.Execution{ExecID: "child_1", ParentExecID: "parent_1", Status: session.ExecutionDone},
			wantTransition: false,
			wantService:    false,
		},
		{
			name:           "session_closed_blocked_in_service",
			closed:         true,
			exec:           &session.Execution{ExecID: "e1", Status: session.ExecutionDone},
			wantTransition: true,
			wantService:    false,
		},
		{
			name:           "failed_blocked_in_service",
			exec:           &session.Execution{ExecID: "e1", Status: session.ExecutionFailed},
			wantTransition: true,
			wantService:    false,
		},
		{
			name:           "interrupted_blocked_in_service",
			exec:           &session.Execution{ExecID: "e1", Status: session.ExecutionInterrupted},
			wantTransition: true,
			wantService:    false,
		},
		{
			name:           "closed_exec_blocked_in_service",
			exec:           &session.Execution{ExecID: "e1", Status: session.ExecutionClosed},
			wantTransition: true,
			wantService:    false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := newState()
			if tc.closed {
				st.Closed = &v1.SessionClosed{}
			}
			for _, id := range tc.superseded {
				st.SupersededExecs[id] = true
			}
			if got := transition.ExecutionSourceRunOpen(st, tc.exec); got != tc.wantTransition {
				t.Fatalf("transition.ExecutionSourceRunOpen = %v, want %v", got, tc.wantTransition)
			}
			if got := executionSourceRunOpen(st, tc.exec); got != tc.wantService {
				t.Fatalf("service.executionSourceRunOpen = %v, want %v", got, tc.wantService)
			}
		})
	}
}
