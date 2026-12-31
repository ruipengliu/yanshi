package service_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestMediaMustBeOwnArtifact(t *testing.T) {
	ctx := context.Background()
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clock.Real{}}
	arts := &artifact.Service{Meta: artifact.NewMemMeta(), Blobs: artifact.NewMemBlobs(), IDs: ids.Sequential("art"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Targets: serviceTargets(t, "a"), Artifacts: arts}
	mine, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	other, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "v", TargetID: "a"})
	own, err := arts.Put(ctx, mine, "photo.png", "image/png", strings.NewReader("png bytes"))
	if err != nil {
		t.Fatal(err)
	}
	theirs, err := arts.Put(ctx, other, "secret.png", "image/png", strings.NewReader("other"))
	if err != nil {
		t.Fatal(err)
	}
	forged := "art_v1_forged"
	if err := arts.Meta.Create(ctx, &artifact.Meta{ID: forged, SessionID: other, MimeType: "image/png"}); err != nil {
		t.Fatal(err)
	}
	before, err := svc.Load(ctx, mine)
	if err != nil {
		t.Fatal(err)
	}
	media := func(m *v1.Media) []*v1.ContentBlock {
		return append(testTextBlocks("看看这张图"), &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: m}})
	}
	for name, m := range map[string]*v1.Media{
		"inline data":            {MimeType: "image/png", Uri: artifact.URI(own.ID), Data: []byte("unchecked bytes"), Size: 1 << 30},
		"external link":          {MimeType: "image/png", Uri: "https://example.com/x.png"},
		"another session's file": {MimeType: "image/png", Uri: artifact.URI(theirs.ID)},
		"unknown artifact":       {MimeType: "image/png", Uri: artifact.URI("art_missing")},
		"forged slot":            {MimeType: "image/png", Uri: artifact.URI(forged)},
	} {
		if _, err := svc.Submit(ctx, mine, media(m)); !errors.Is(err, service.ErrInvalid) {
			t.Errorf("%s: %v, want invalid", name, err)
		}
		after, err := svc.Load(ctx, mine)
		if err != nil || after.Seq != before.Seq {
			t.Fatalf("%s changed the log: %v", name, err)
		}
	}
	in := media(&v1.Media{MimeType: "text/plain", Uri: artifact.URI(own.ID), Size: 1, Name: "fake.txt"})
	if _, err := svc.Submit(ctx, mine, in); err != nil {
		t.Fatal(err)
	}
	if in[1].GetMedia().GetMimeType() != "text/plain" {
		t.Fatal("the caller's input was modified")
	}
	st, _ := svc.Load(ctx, mine)
	var logged *v1.Media
	for _, e := range st.ContextFacts {
		for _, b := range e.GetInputAccepted().GetInput() {
			if b.GetMedia() != nil {
				logged = b.GetMedia()
			}
		}
	}
	if logged.GetMimeType() != "image/png" || logged.GetSize() != uint64(own.Size) || logged.GetName() != "photo.png" || len(logged.GetData()) != 0 {
		t.Fatalf("logged media = %v", logged)
	}
}
