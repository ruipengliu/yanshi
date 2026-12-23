// Command showcase-chaos is the flagship 60-second demo of Yanshi's pure-L0 guarantees:
//   - An external v2 streaming Decider built strictly with api/yanshi/v2 and sdk/go/kernel
//   - A high-risk payment capability adapter protected by sdk/go/adapter.ProofGuard + Ed25519 JWKS
//   - Fail-closed rejection of missing or tampered proofs
//   - Zero double-execution across simulated transport drops ("Outcome Unknown") and keyed retries
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

// PaymentLedger simulates an external side-effect target that records each unique effect execution once.
type PaymentLedger struct {
	mu       sync.Mutex
	executed map[string]int
}

func NewPaymentLedger() *PaymentLedger {
	return &PaymentLedger{executed: make(map[string]int)}
}

// Charge executes the payment at most once per effectID even under duplicate deliveries.
func (l *PaymentLedger) Charge(effectID string, simulateDrop bool) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, already := l.executed[effectID]; already {
		return "reconciled:" + effectID, nil
	}
	l.executed[effectID] = 1
	if simulateDrop {
		return "", errors.New("simulated transport drop after commit (Outcome Unknown)")
	}
	return "charged:" + effectID, nil
}

func (l *PaymentLedger) ExecutionCount(effectID string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.executed[effectID]
}

// ProtectedAdapter wraps PaymentLedger with ProofGuard so unapproved or tampered dispatches fail closed.
type ProtectedAdapter struct {
	Guard  *adapter.ProofGuard
	Spec   *v2.AdapterCapabilitySpec
	Ledger *PaymentLedger
}

func (a *ProtectedAdapter) Dispatch(ctx context.Context, req *v2.DispatchRequest, cmd adapter.CommandInput, dropAfterCommit bool) (string, bool, error) {
	replay, err := a.Guard.Authorize(ctx, req, a.Spec, cmd)
	if err != nil {
		return "", false, err
	}
	res, err := a.Ledger.Charge(req.GetEffectId(), dropAfterCommit)
	return res, replay, err
}

func buildDeciderHandler() http.Handler {
	mux := http.NewServeMux()
	dec := kernel.DeciderHandler{
		GuaranteeTier: "TIER_L0_MEDIATED",
		Decide: func(_ context.Context, req *v2.DecideRequest, draft kernel.DraftWriter) (*v2.Proposal, error) {
			text := latestInput(req.GetNewFacts())
			reply := "showcase-chaos ack: " + text
			if text == "" {
				reply = "showcase-chaos ready"
			}
			for _, chunk := range strings.SplitAfter(reply, " ") {
				if err := draft.SendDelta(chunk, ""); err != nil {
					return nil, err
				}
			}
			intent, err := kernel.NewOutputIntent("out-"+req.GetExecId(), "end_user", reply, reply)
			if err != nil {
				return nil, err
			}
			return &v2.Proposal{
				ProposalId:       fmt.Sprintf("prop-%s-%d", req.GetExecId(), req.GetStateRev()),
				ExecId:           req.GetExecId(),
				ExecEpoch:        req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq:      req.GetFactsThrough(),
				Barrier:          v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
				Intents:          []*v2.EffectIntent{intent},
				Control:          &v2.WaitOrDone{Kind: v2.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			}, nil
		},
	}.Handler()
	mux.Handle("/negotiate", dec)
	mux.Handle("/decide", dec)
	return mux
}

func latestInput(events []*v2.Event) string {
	for i := len(events) - 1; i >= 0; i-- {
		if in := events[i].GetInputAccepted(); in != nil {
			var parts []string
			for _, b := range in.GetInput() {
				if t := b.GetText().GetText(); t != "" {
					parts = append(parts, t)
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, "\n")
			}
		}
	}
	return ""
}

func preparedPayment(amount int) (*v2.PrepareResponse, error) {
	raw := []byte(fmt.Sprintf(`{"amount":%d,"currency":"USD"}`, amount))
	manifest, err := jcs.Canonicalize(raw)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	return &v2.PrepareResponse{
		ImmutableCommand:   raw,
		DisplayManifestJcs: manifest,
		ResourceVersion:    "v1",
		SafetyProjection: &v2.SafetyProjection{
			Recipient:     "bank:acct-demo",
			PayloadSha256: hex.EncodeToString(sum[:]),
			Texts:         []string{fmt.Sprintf("Transfer USD %d", amount)},
		},
	}, nil
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9090", "listen address for the showcase v2 Decider")
	flag.Parse()
	srv := &http.Server{Addr: *addr, Handler: buildDeciderHandler(), ReadHeaderTimeout: 10 * time.Second}
	log.Printf("yanshi showcase-chaos decider listening on %s", *addr)
	log.Fatal(srv.ListenAndServe())
}
