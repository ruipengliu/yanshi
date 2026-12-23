package node

import (
	"context"
	"testing"
	"testing/synctest"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func TestMemInboxWaiterKeyIncludesEndUser(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := NewMemInbox()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- in.Wait(ctx, "a:b", "node:12", 0) }()
		synctest.Wait()
		if err := in.Put(ctx, "a", "node:12", &v2.Invoke{CallId: "c"}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("another end user signaled the waiter")
		default:
		}
		if err := in.Put(ctx, "a:b", "node:12", &v2.Invoke{CallId: "c"}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("own change did not signal the waiter")
		}
	})
}
