package engine

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/mynaparrot/plugnmeet-loadtester/internal/report"
	"github.com/mynaparrot/plugnmeet-loadtester/internal/transport"
	"github.com/mynaparrot/plugnmeet-protocol/plugnmeet"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type tokenRequest struct {
	roomID  string
	userID  string
	isAdmin bool
}

func newTokenTestServer(t *testing.T) (*httptest.Server, func() []tokenRequest) {
	t.Helper()
	var (
		mu   sync.Mutex
		reqs []tokenRequest
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/auth/room/getJoinToken" {
			http.Error(w, "unexpected path", http.StatusNotFound)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var req plugnmeet.GenerateTokenReq
		if err := protojson.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		reqs = append(reqs, tokenRequest{
			roomID:  req.GetRoomId(),
			userID:  req.GetUserInfo().GetUserId(),
			isAdmin: req.GetUserInfo().GetIsAdmin(),
		})
		mu.Unlock()

		out, err := protojson.Marshal(&plugnmeet.GenerateTokenRes{
			Status: true,
			Token:  proto.String("token-" + req.GetUserInfo().GetUserId()),
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []tokenRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]tokenRequest(nil), reqs...)
	}
}

func TestBuildParamsAdminPolicyByRoomOrigin(t *testing.T) {
	srv, requests := newTokenTestServer(t)
	client := transport.NewClient(srv.URL, "key", "secret")
	cfg := Config{Users: 4}

	tests := []struct {
		name      string
		room      string
		created   bool
		uIdx      int
		gen       int
		wantAdmin bool
	}{
		{name: "created room first user", room: "created-room", created: true, uIdx: 0, gen: 1, wantAdmin: true},
		{name: "created room nonzero user", room: "created-room", created: true, uIdx: 1, gen: 1, wantAdmin: false},
		{name: "created room churn replacement", room: "created-room", created: true, uIdx: 0, gen: 2, wantAdmin: true},
		{name: "existing room first user", room: "existing-room", created: false, uIdx: 0, gen: 1, wantAdmin: false},
		{name: "existing room nonzero user", room: "existing-room", created: false, uIdx: 2, gen: 1, wantAdmin: false},
		{name: "existing room churn replacement", room: "existing-room", created: false, uIdx: 0, gen: 2, wantAdmin: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := len(requests())
			rep := report.New()
			p, err := buildParams(client, rep, "run1", tc.room, tc.created, 0, tc.uIdx, tc.gen, cfg)
			if err != nil {
				t.Fatalf("buildParams: %v", err)
			}
			reqs := requests()[before:]
			if len(reqs) != 1 {
				t.Fatalf("token requests = %d, want 1", len(reqs))
			}
			if reqs[0].roomID != tc.room {
				t.Fatalf("token request room = %q, want %q", reqs[0].roomID, tc.room)
			}
			if reqs[0].userID != p.UserID {
				t.Fatalf("token request user = %q, want %q", reqs[0].userID, p.UserID)
			}
			if reqs[0].isAdmin != tc.wantAdmin {
				t.Fatalf("token request isAdmin = %v, want %v", reqs[0].isAdmin, tc.wantAdmin)
			}
			if p.IsAdmin != tc.wantAdmin {
				t.Fatalf("Params.IsAdmin = %v, want %v", p.IsAdmin, tc.wantAdmin)
			}
			if p.Token != "token-"+p.UserID {
				t.Fatalf("token = %q, want %q", p.Token, "token-"+p.UserID)
			}
			if p.Idx != tc.uIdx {
				t.Fatalf("Idx = %d, want %d", p.Idx, tc.uIdx)
			}
		})
	}
}

func TestBuildParamsKeepsRoomPoliciesIndependent(t *testing.T) {
	srv, requests := newTokenTestServer(t)
	client := transport.NewClient(srv.URL, "key", "secret")
	cfg := Config{Users: 4}
	policies := map[string]bool{
		"created-room":  true,
		"existing-room": false,
	}

	for _, room := range []string{"created-room", "existing-room", "created-room", "existing-room"} {
		created := policies[room]
		p, err := buildParams(client, report.New(), "run1", room, created, 0, 0, 1, cfg)
		if err != nil {
			t.Fatalf("buildParams(%s): %v", room, err)
		}
		if p.IsAdmin != created {
			t.Fatalf("room %s Params.IsAdmin = %v, want %v", room, p.IsAdmin, created)
		}
		reqs := requests()
		last := reqs[len(reqs)-1]
		if last.roomID != room || last.isAdmin != created {
			t.Fatalf("room %s token request = %+v, want admin=%v", room, last, created)
		}
	}
}
