package user

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mynaparrot/plugnmeet-loadtester/internal/media"
	"github.com/mynaparrot/plugnmeet-loadtester/internal/report"
	"github.com/mynaparrot/plugnmeet-loadtester/internal/transport"
	"github.com/mynaparrot/plugnmeet-protocol/plugnmeet"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type publishedMsg struct {
	subject string
	data    []byte
}

type fakeNATS struct {
	mu          sync.Mutex
	published   []publishedMsg
	subs        []string
	drained     bool
	closed      bool
	failPublish bool
	onPublish   func(subject string, data []byte)
	onDrain     func()
	onClose     func()
}

func (f *fakeNATS) Publish(subject string, data []byte) error {
	f.mu.Lock()
	if f.closed || f.drained || f.failPublish {
		f.mu.Unlock()
		return nats.ErrConnectionClosed
	}
	f.published = append(f.published, publishedMsg{subject: subject, data: append([]byte(nil), data...)})
	cb := f.onPublish
	f.mu.Unlock()
	if cb != nil {
		cb(subject, data)
	}
	return nil
}

func (f *fakeNATS) Subscribe(subject string, handler nats.MsgHandler) (*nats.Subscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || f.drained {
		return nil, nats.ErrConnectionClosed
	}
	f.subs = append(f.subs, subject)
	return nil, nil
}

func (f *fakeNATS) Flush() error { return nil }

func (f *fakeNATS) Drain() error {
	f.mu.Lock()
	f.drained = true
	f.closed = true
	cb := f.onDrain
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
	return nil
}

func (f *fakeNATS) Close() {
	f.mu.Lock()
	f.closed = true
	cb := f.onClose
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (f *fakeNATS) setFailPublish(v bool) {
	f.mu.Lock()
	f.failPublish = v
	f.mu.Unlock()
}

func (f *fakeNATS) events() map[plugnmeet.NatsMsgClientToServerEvents]int {
	f.mu.Lock()
	pubs := append([]publishedMsg(nil), f.published...)
	f.mu.Unlock()
	out := make(map[plugnmeet.NatsMsgClientToServerEvents]int)
	for _, p := range pubs {
		var m plugnmeet.NatsMsgClientToServer
		if err := proto.Unmarshal(p.data, &m); err == nil {
			out[m.GetEvent()]++
		}
	}
	return out
}

func (f *fakeNATS) subjects() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.subs...)
}

func (f *fakeNATS) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

func (f *fakeNATS) isDrained() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.drained
}

func mustJSON(t *testing.T, v proto.Message) string {
	t.Helper()
	b, err := protojson.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func userMetadataJSON(t *testing.T, wait, presenter bool) string {
	return mustJSON(t, &plugnmeet.UserMetadata{
		WaitForApproval: wait,
		IsPresenter:     presenter,
	})
}

func metadataUpdateJSON(t *testing.T, userID, metadata string) string {
	return mustJSON(t, &plugnmeet.NatsUserMetadataUpdate{
		UserId:   userID,
		Metadata: metadata,
	})
}

func serverEnvelope(t *testing.T, ev plugnmeet.NatsMsgServerToClientEvents, msg string) []byte {
	t.Helper()
	b, err := proto.Marshal(&plugnmeet.NatsMsgServerToClient{
		Event: ev,
		Msg:   msg,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func deliverServer(t *testing.T, u *runner, ev plugnmeet.NatsMsgServerToClientEvents, msg string) {
	t.Helper()
	u.onMsg(&nats.Msg{
		Subject: "_INBOX.room1.user1.events",
		Data:    serverEnvelope(t, ev, msg),
	})
}

func newWaitingTestRunner(rep *report.Collector) *runner {
	if rep == nil {
		rep = report.New()
	}
	return &runner{
		p: Params{
			RoomID:    "room1",
			UserID:    "user1",
			Name:      "User",
			Rep:       rep,
			MediaRole: media.RoleCore,
			RunID:     "run1",
		},
		cfg: transport.SessionConfig{
			RoomID: "room1",
			UserID: "user1",
			Subjects: &plugnmeet.NatsSubjects{
				SystemJsWorker:   "sysJs",
				SystemCoreWorker: "sysCore",
				SystemPublic:     "sysPublic",
				SystemPrivate:    "sysPrivate",
				Chat:             "chat",
				Whiteboard:       "whiteboard",
				DataChannel:      "dataChannel",
			},
		},
		token:       "token1",
		chInit:      make(chan *plugnmeet.NatsInitialData, 4),
		chUL:        make(chan struct{}, 128),
		admittedCh:  make(chan struct{}),
		peerSet:     make(map[string]struct{}),
		peerWaiting: make(map[string]bool),
		seenKinds:   make(map[plugnmeet.NatsMsgServerToClientEvents]struct{}),
		joinedSeen:  make(map[string]struct{}),
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func channelClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func initialResponder(u *runner, wait bool, active bool) func(string, []byte) {
	return func(_ string, data []byte) {
		var req plugnmeet.NatsMsgClientToServer
		if err := proto.Unmarshal(data, &req); err != nil {
			return
		}
		switch req.GetEvent() {
		case plugnmeet.NatsMsgClientToServerEvents_REQ_INITIAL_DATA:
			b, _ := proto.Marshal(&plugnmeet.NatsMsgServerToClient{
				Event: plugnmeet.NatsMsgServerToClientEvents_RES_INITIAL_DATA,
				Msg:   initialDataJSONForCallback(wait),
			})
			u.onMsg(&nats.Msg{Subject: "_INBOX.room1.user1.events", Data: b})
		case plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST:
			if !active {
				return
			}
			b, _ := proto.Marshal(&plugnmeet.NatsMsgServerToClient{
				Event: plugnmeet.NatsMsgServerToClientEvents_RES_JOINED_USERS_LIST,
				Msg:   `{"chunk":0,"total":1,"users":[]}`,
			})
			u.onMsg(&nats.Msg{Subject: "_INBOX.room1.user1.events", Data: b})
		}
	}
}

func initialDataJSONForCallback(wait bool) string {
	md, _ := protojson.Marshal(&plugnmeet.UserMetadata{
		WaitForApproval: wait,
		IsPresenter:     true,
	})
	init, _ := protojson.Marshal(&plugnmeet.NatsInitialData{
		LocalUser: &plugnmeet.NatsKvUserInfo{
			UserId:      "user1",
			Name:        "User",
			IsPresenter: true,
			Metadata:    string(md),
		},
	})
	return string(init)
}

func activeJoinResponder(u *runner) func(string, []byte) {
	return func(_ string, data []byte) {
		var req plugnmeet.NatsMsgClientToServer
		if err := proto.Unmarshal(data, &req); err != nil {
			return
		}
		if req.GetEvent() == plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST {
			b, _ := proto.Marshal(&plugnmeet.NatsMsgServerToClient{
				Event: plugnmeet.NatsMsgServerToClientEvents_RES_JOINED_USERS_LIST,
				Msg:   `{"chunk":0,"total":1,"users":[]}`,
			})
			u.onMsg(&nats.Msg{Subject: "_INBOX.room1.user1.events", Data: b})
		}
	}
}

func TestInitialMetadataWaitingClassification(t *testing.T) {
	tests := []struct {
		name        string
		wait        bool
		wantWaiting bool
	}{
		{name: "waiting room user", wait: true, wantWaiting: true},
		{name: "regular user", wait: false, wantWaiting: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rep := report.New()
			u := newWaitingTestRunner(rep)
			conn := &fakeNATS{onPublish: initialResponder(u, tc.wait, false)}
			u.setConn(conn, nil)

			if err := u.initialHandshake(context.Background()); err != nil {
				t.Fatalf("initialHandshake: %v", err)
			}
			if got := u.waiting.Load(); got != tc.wantWaiting {
				t.Fatalf("waiting = %v, want %v", got, tc.wantWaiting)
			}
			wantWaitingCount := 0
			if tc.wantWaiting {
				wantWaitingCount = 1
			}
			if got := rep.Waiting(); got != wantWaitingCount {
				t.Fatalf("report waiting = %d, want %d", got, wantWaitingCount)
			}
			if rep.Joined() != 0 || rep.RoomLive("room1") != 0 {
				t.Fatalf("unexpected joined/live before activation: joined=%d live=%d", rep.Joined(), rep.RoomLive("room1"))
			}
		})
	}

	t.Run("missing local user does not activate", func(t *testing.T) {
		rep := report.New()
		u := newWaitingTestRunner(rep)
		conn := &fakeNATS{}
		conn.onPublish = func(_ string, data []byte) {
			var req plugnmeet.NatsMsgClientToServer
			if err := proto.Unmarshal(data, &req); err != nil || req.GetEvent() != plugnmeet.NatsMsgClientToServerEvents_REQ_INITIAL_DATA {
				return
			}
			b, _ := protojson.Marshal(&plugnmeet.NatsInitialData{})
			env, _ := proto.Marshal(&plugnmeet.NatsMsgServerToClient{
				Event: plugnmeet.NatsMsgServerToClientEvents_RES_INITIAL_DATA,
				Msg:   string(b),
			})
			u.onMsg(&nats.Msg{Subject: "_INBOX.room1.user1.events", Data: env})
		}
		u.setConn(conn, nil)
		if err := u.initialHandshake(context.Background()); err == nil {
			t.Fatal("expected missing local_user error")
		}
		if u.waiting.Load() {
			t.Fatal("missing local_user must not enter waiting")
		}
		if rep.Joined() != 0 || rep.Waiting() != 0 {
			t.Fatalf("unexpected accounting: joined=%d waiting=%d", rep.Joined(), rep.Waiting())
		}
		if rep.Errors() == 0 {
			t.Fatal("expected missing local_user error to be reported")
		}
	})

	t.Run("malformed initial metadata does not activate", func(t *testing.T) {
		rep := report.New()
		u := newWaitingTestRunner(rep)
		conn := &fakeNATS{}
		conn.onPublish = func(_ string, data []byte) {
			var req plugnmeet.NatsMsgClientToServer
			if err := proto.Unmarshal(data, &req); err != nil || req.GetEvent() != plugnmeet.NatsMsgClientToServerEvents_REQ_INITIAL_DATA {
				return
			}
			bad := &plugnmeet.NatsInitialData{
				LocalUser: &plugnmeet.NatsKvUserInfo{
					UserId:   "user1",
					Metadata: "{not-json",
				},
			}
			b, _ := protojson.Marshal(bad)
			env, _ := proto.Marshal(&plugnmeet.NatsMsgServerToClient{
				Event: plugnmeet.NatsMsgServerToClientEvents_RES_INITIAL_DATA,
				Msg:   string(b),
			})
			u.onMsg(&nats.Msg{Subject: "_INBOX.room1.user1.events", Data: env})
		}
		u.setConn(conn, nil)
		if err := u.initialHandshake(context.Background()); err == nil {
			t.Fatal("expected malformed metadata error")
		}
		if u.waiting.Load() {
			t.Fatal("malformed metadata must not enter waiting")
		}
		if rep.Joined() != 0 || rep.Waiting() != 0 {
			t.Fatalf("unexpected accounting: joined=%d waiting=%d", rep.Joined(), rep.Waiting())
		}
		if rep.Errors() == 0 {
			t.Fatal("expected decode error to be reported")
		}
	})
}

func TestMetadataUpdateAdmissionTransitions(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	u.waiting.Store(true)

	// Other users' updates must never admit this user.
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "other-user", userMetadataJSON(t, false, false)))
	if channelClosed(u.admittedCh) {
		t.Fatal("other user's update admitted this user")
	}

	// Malformed self metadata must not admit.
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", "{not-json"))
	if channelClosed(u.admittedCh) {
		t.Fatal("malformed metadata admitted this user")
	}

	// Self wait=true is not admission.
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", userMetadataJSON(t, true, false)))
	if channelClosed(u.admittedCh) {
		t.Fatal("wait=true update admitted this user")
	}

	// Valid self wait=false admits exactly once (a duplicate must not panic).
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", userMetadataJSON(t, false, false)))
	if !channelClosed(u.admittedCh) {
		t.Fatal("self wait=false update did not admit")
	}
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", userMetadataJSON(t, false, false)))
	if !channelClosed(u.admittedCh) {
		t.Fatal("admitted channel should stay closed")
	}
}

func TestWaitingLifecycleNoForbiddenTrafficAndAdmission(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	waitConn := &fakeNATS{onPublish: initialResponder(u, true, false)}
	u.setConn(waitConn, nil)
	if _, err := u.subscribePrivateOn(waitConn); err != nil {
		t.Fatalf("private subscribe: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.cancel = cancel
	if err := u.initialHandshake(ctx); err != nil {
		t.Fatalf("initialHandshake: %v", err)
	}
	if !u.waiting.Load() {
		t.Fatal("expected waiting state")
	}
	if got := rep.Waiting(); got != 1 {
		t.Fatalf("waiting before approval = %d, want 1", got)
	}

	connectCh := make(chan transport.SessionConfig, 4)
	connCh := make(chan *fakeNATS, 4)
	var waitingAtConnect atomic.Int64
	u.connect = func(cfg transport.SessionConfig) (natsConn, error) {
		waitingAtConnect.Store(int64(rep.Waiting()))
		connectCh <- cfg
		nc := &fakeNATS{onPublish: activeJoinResponder(u)}
		connCh <- nc
		return nc, nil
	}

	errCh := make(chan error, 1)
	go func() { errCh <- u.runAfterInitial(ctx, cancel) }()

	waitFor(t, "waiting PING", func() bool {
		ev := waitConn.events()
		return ev[plugnmeet.NatsMsgClientToServerEvents_PING] > 0
	})

	// While waiting, only permitted keepalive/initial traffic may be sent.
	allowed := map[plugnmeet.NatsMsgClientToServerEvents]bool{
		plugnmeet.NatsMsgClientToServerEvents_REQ_INITIAL_DATA:    true,
		plugnmeet.NatsMsgClientToServerEvents_REQ_RENEW_PNM_TOKEN: true,
		plugnmeet.NatsMsgClientToServerEvents_REQ_LEAVE_ROOM:      true,
		plugnmeet.NatsMsgClientToServerEvents_PING:                true,
	}
	for ev := range waitConn.events() {
		if !allowed[ev] {
			t.Fatalf("forbidden waiting traffic sent: %s", ev)
		}
	}
	if got := waitConn.subjects(); len(got) != 1 || got[0] != "_INBOX.room1.user1.events" {
		t.Fatalf("waiting subscriptions = %v, want only private inbox", got)
	}

	// Other/malformed/wait=true updates do not trigger a reconnect.
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "other-user", userMetadataJSON(t, false, false)))
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", "{not-json"))
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", userMetadataJSON(t, true, false)))
	select {
	case cfg := <-connectCh:
		t.Fatalf("unexpected reconnect before valid admission: token=%q", cfg.AccessToken)
	default:
	}

	// Token renewal while waiting must be used for the admission reconnect.
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_RESP_RENEW_PNM_TOKEN, "renewed-token")
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", userMetadataJSON(t, false, false)))
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", userMetadataJSON(t, false, false)))

	var cfg transport.SessionConfig
	select {
	case cfg = <-connectCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for admission reconnect")
	}
	if cfg.AccessToken != "renewed-token" {
		t.Fatalf("admission reconnect token = %q, want renewed-token", cfg.AccessToken)
	}
	if cfg.TokenHandler == nil {
		t.Fatal("admission reconnect must configure a token handler")
	}
	if got := cfg.TokenHandler(); got != "renewed-token" {
		t.Fatalf("admission token handler returned %q, want renewed-token", got)
	}
	var activeConn *fakeNATS
	select {
	case activeConn = <-connCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out receiving admission connection")
	}

	waitFor(t, "active join accounting", func() bool {
		return rep.Joined() == 1 && rep.RoomLive("room1") == 1 && rep.IsLive("user1")
	})
	if got := waitingAtConnect.Load(); got != 0 {
		t.Fatalf("waiting at admission reconnect = %d, want 0", got)
	}
	if got := rep.Waiting(); got != 0 {
		t.Fatalf("waiting after admission = %d, want 0", got)
	}
	if got := rep.Snapshot().RoomsWaiting; len(got) != 0 {
		t.Fatalf("rooms_waiting after admission = %v, want empty", got)
	}
	if !waitConn.isClosed() {
		t.Fatal("old waiting connection was not closed after admission")
	}

	subs := activeConn.subjects()
	wantSubs := map[string]bool{
		"_INBOX.room1.user1.events": true,
		"chat.room1":                true,
		"whiteboard.room1":          true,
		"dataChannel.room1":         true,
		"sysPublic.room1":           true,
	}
	if len(subs) != len(wantSubs) {
		t.Fatalf("active subscriptions = %v, want %v", subs, wantSubs)
	}
	for _, s := range subs {
		if !wantSubs[s] {
			t.Fatalf("unexpected subscription %q (all: %v)", s, subs)
		}
	}

	ev := activeConn.events()
	if ev[plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST] != 1 {
		t.Fatalf("users list request count = %d, want 1", ev[plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST])
	}
	if ev[plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA] != 1 {
		t.Fatalf("media data request count = %d, want 1", ev[plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA])
	}
	if ev[plugnmeet.NatsMsgClientToServerEvents_SESSION_DATA_FETCH_REQUEST] != 4 {
		t.Fatalf("session data fetch count = %d, want 4", ev[plugnmeet.NatsMsgClientToServerEvents_SESSION_DATA_FETCH_REQUEST])
	}
	if ev[plugnmeet.NatsMsgClientToServerEvents_REQ_INITIAL_DATA] != 0 {
		t.Fatal("initial data must not be re-requested after admission")
	}
	if ev[plugnmeet.NatsMsgClientToServerEvents_PING] != 0 {
		t.Fatal("keepalive timer was duplicated after admission")
	}

	// Duplicate admission must not reinitialize or reconnect again.
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", userMetadataJSON(t, false, false)))
	select {
	case cfg := <-connectCh:
		t.Fatalf("duplicate admission triggered reconnect: token=%q", cfg.AccessToken)
	case <-time.After(50 * time.Millisecond):
	}
	if rep.Joined() != 1 {
		t.Fatalf("joined = %d after duplicate admission, want 1", rep.Joined())
	}

	// SESSION_ENDED in active state shuts down cleanly and removes the live user.
	errBefore := rep.Errors()
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_SESSION_ENDED, "notifications.room-disconnected")
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("SESSION_ENDED returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not exit after SESSION_ENDED")
	}
	if rep.RoomLive("room1") != 0 || rep.IsLive("user1") {
		t.Fatalf("phantom live user after SESSION_ENDED: live=%d", rep.RoomLive("room1"))
	}
	if rep.Errors() != errBefore {
		t.Fatalf("SESSION_ENDED added an error kind: before=%d after=%d", errBefore, rep.Errors())
	}
	if !activeConn.isClosed() {
		t.Fatal("active connection was not closed after SESSION_ENDED")
	}
	if u.runErr != nil {
		t.Fatalf("unexpected runErr: %v", u.runErr)
	}
}

func TestWaitingCancellationAndSessionEndedAreClean(t *testing.T) {
	tests := []struct {
		name  string
		endBy string
	}{
		{name: "runner cancellation", endBy: "cancel"},
		{name: "SESSION_ENDED", endBy: "session"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rep := report.New()
			u := newWaitingTestRunner(rep)
			u.waiting.Store(true)
			rep.AddWaiting("room1", "user1")
			conn := &fakeNATS{}
			u.setConn(conn, nil)
			if _, err := u.subscribePrivateOn(conn); err != nil {
				t.Fatalf("private subscribe: %v", err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			u.cancel = cancel
			var connectCalls atomic.Int32
			u.connect = func(transport.SessionConfig) (natsConn, error) {
				connectCalls.Add(1)
				return nil, errors.New("unexpected reconnect")
			}
			errCh := make(chan error, 1)
			go func() { errCh <- u.runAfterInitial(ctx, cancel) }()

			waitFor(t, "waiting PING", func() bool {
				return conn.events()[plugnmeet.NatsMsgClientToServerEvents_PING] > 0
			})
			if got := rep.Waiting(); got != 1 {
				t.Fatalf("waiting before %s = %d, want 1", tc.endBy, got)
			}
			switch tc.endBy {
			case "cancel":
				cancel()
			case "session":
				deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_SESSION_ENDED, "ended")
			}
			select {
			case err := <-errCh:
				if err != nil {
					t.Fatalf("runner returned error: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("runner did not exit")
			}
			if got := connectCalls.Load(); got != 0 {
				t.Fatalf("reconnect called %d times, want 0", got)
			}
			if rep.Joined() != 0 || rep.RoomLive("room1") != 0 || rep.IsLive("user1") {
				t.Fatalf("never-active user counted as live: joined=%d live=%d", rep.Joined(), rep.RoomLive("room1"))
			}
			if got := rep.Waiting(); got != 0 {
				t.Fatalf("waiting after %s = %d, want 0", tc.endBy, got)
			}
			if got := rep.Snapshot().RoomsWaiting; len(got) != 0 {
				t.Fatalf("rooms_waiting after %s = %v, want empty", tc.endBy, got)
			}
			if rep.Errors() != 0 {
				t.Fatalf("expected no protocol errors, got %d error kinds", rep.Errors())
			}
			if !conn.isClosed() {
				t.Fatal("connection was not closed")
			}
		})
	}
}

func TestAdmissionReconnectFailureRemovesWaiting(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	u.waiting.Store(true)
	rep.AddWaiting("room1", "user1")
	conn := &fakeNATS{}
	u.setConn(conn, nil)
	if _, err := u.subscribePrivateOn(conn); err != nil {
		t.Fatalf("private subscribe: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.cancel = cancel
	u.connect = func(transport.SessionConfig) (natsConn, error) {
		return nil, errors.New("dial failed")
	}
	errCh := make(chan error, 1)
	go func() { errCh <- u.runAfterInitial(ctx, cancel) }()

	waitFor(t, "waiting PING", func() bool {
		return conn.events()[plugnmeet.NatsMsgClientToServerEvents_PING] > 0
	})
	if got := rep.Waiting(); got != 1 {
		t.Fatalf("waiting before approval = %d, want 1", got)
	}
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", userMetadataJSON(t, false, false)))
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected admission reconnect error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not exit after failed admission reconnect")
	}
	if got := rep.Waiting(); got != 0 {
		t.Fatalf("waiting after failed admission reconnect = %d, want 0", got)
	}
	if got := rep.Snapshot().RoomsWaiting; len(got) != 0 {
		t.Fatalf("rooms_waiting after failed reconnect = %v, want empty", got)
	}
	if rep.Joined() != 0 || rep.RoomLive("room1") != 0 || rep.IsLive("user1") {
		t.Fatalf("failed admission counted as joined/live: joined=%d live=%d", rep.Joined(), rep.RoomLive("room1"))
	}
}

func TestNonWaitingRoomKeepsActiveJoinWithoutReconnect(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	conn := &fakeNATS{onPublish: initialResponder(u, false, true)}
	u.setConn(conn, nil)
	if _, err := u.subscribePrivateOn(conn); err != nil {
		t.Fatalf("private subscribe: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.cancel = cancel
	if err := u.initialHandshake(ctx); err != nil {
		t.Fatalf("initialHandshake: %v", err)
	}
	if u.waiting.Load() {
		t.Fatal("regular user must not enter waiting")
	}

	var connectCalls atomic.Int32
	u.connect = func(transport.SessionConfig) (natsConn, error) {
		connectCalls.Add(1)
		return nil, errors.New("admission reconnect must not happen")
	}
	errCh := make(chan error, 1)
	go func() { errCh <- u.runAfterInitial(ctx, cancel) }()

	waitFor(t, "active join", func() bool {
		return rep.Joined() == 1 && rep.RoomLive("room1") == 1 && rep.IsLive("user1")
	})
	if got := connectCalls.Load(); got != 0 {
		t.Fatalf("regular room triggered %d admission reconnects", got)
	}
	ev := conn.events()
	if ev[plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST] != 1 {
		t.Fatalf("users list request count = %d, want 1", ev[plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST])
	}
	if ev[plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA] != 1 {
		t.Fatalf("media data request count = %d, want 1", ev[plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA])
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("runAfterInitial: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not exit on cancellation")
	}
	if !conn.isDrained() {
		t.Fatal("regular shutdown should drain connection")
	}
}

func TestActiveJoinFailureIsNotCountedAsJoined(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	conn := &fakeNATS{onPublish: initialResponder(u, false, true)}
	u.setConn(conn, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.cancel = cancel
	if err := u.initialHandshake(ctx); err != nil {
		t.Fatalf("initialHandshake: %v", err)
	}
	conn.setFailPublish(true)
	if err := u.runAfterInitial(ctx, cancel); err == nil {
		t.Fatal("expected active join failure")
	}
	if rep.Joined() != 0 || rep.RoomLive("room1") != 0 || rep.IsLive("user1") {
		t.Fatalf("failed active join counted: joined=%d live=%d", rep.Joined(), rep.RoomLive("room1"))
	}
	if rep.Errors() == 0 {
		t.Fatal("expected join error to be recorded")
	}
}

func TestUsersListExcludesWaitingFromSyncAndPeerSelection(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)

	mkUser := func(id string, joinedAt uint64, wait bool) json.RawMessage {
		ui := &plugnmeet.NatsKvUserInfo{
			UserId:   id,
			JoinedAt: joinedAt,
			Metadata: userMetadataJSON(t, wait, false),
		}
		b, err := protojson.Marshal(ui)
		if err != nil {
			t.Fatal(err)
		}
		return json.RawMessage(b)
	}
	env := map[string]any{
		"chunk": 0,
		"total": 1,
		"users": []json.RawMessage{
			mkUser("waiting-user", 1, true),
			mkUser("approved-user", 2, false),
		},
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	u.onUsersList(string(raw))

	if got := u.pickDonor(); got != "approved-user" {
		t.Fatalf("donor = %q, want approved-user", got)
	}
	if got := u.syncTargets(); len(got) != 1 || got[0] != "approved-user" {
		t.Fatalf("sync targets = %v, want [approved-user]", got)
	}
	if got := u.pickPeer(); got != "approved-user" {
		t.Fatalf("pickPeer = %q, want approved-user", got)
	}

	// Once the earlier waiting user is approved, a metadata update makes them eligible.
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "waiting-user", userMetadataJSON(t, false, false)))
	targets := u.syncTargets()
	if len(targets) != 2 {
		t.Fatalf("sync targets after approval = %v, want 2 targets", targets)
	}

	// Marking the approved user as waiting excludes them again.
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "approved-user", userMetadataJSON(t, true, false)))
	for _, id := range u.syncTargets() {
		if id == "approved-user" {
			t.Fatalf("waiting peer %q still selected as sync target: %v", id, u.syncTargets())
		}
	}
	if got := u.pickPeer(); got == "approved-user" {
		t.Fatalf("waiting peer selected by pickPeer")
	}
}
