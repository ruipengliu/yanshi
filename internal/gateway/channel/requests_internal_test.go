package channel

import (
	"fmt"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/policy"
)

func TestClientErrorHidesDisclosureDetails(t *testing.T) {
	e := (&Handler{}).clientError(fmt.Errorf("%w: sensitive", policy.ErrDenied))
	if e.Code != "forbidden" || e.Message != "forbidden" {
		t.Fatalf("disclosure error code=%s", e.Code)
	}
}
