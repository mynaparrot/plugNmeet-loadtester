package user

import (
	"context"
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
	"google.golang.org/protobuf/proto"
)

type fakeMedia struct {
	start func(context.Context) error
	stop  func()
}

func (f *fakeMedia) Start(ctx context.Context) error {
	if f.start != nil {
		return f.start(ctx)
	}
	return nil
}

func (f *fakeMedia) Stop() {
	if f.stop != nil {
		f.stop()
	}
}

func TestSessionEndedClosesNATSBeforeStoppingMedia(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	var (
		mu    sync.Mutex
		order []string
	)
	record := func(event string) {
		mu.Lock()
		order = append(order, event)
		mu.Unlock()
	}
	conn := &fakeNATS{onPublish: initialResponder(u, false, true)}
	conn.onClose = func() { record("nats.close") }
	conn.onDrain = func() { record("nats.drain") }
	u.setConn(conn, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.cancel = cancel
	if err := u.initialHandshake(ctx); err != nil {
		t.Fatalf("initialHandshake: %v", err)
	}

	var liveAtMediaStop, closedAtMediaStop bool
	u.media = &fakeMedia{stop: func() {
		record("media.stop")
		liveAtMediaStop = rep.IsLive("user1")
		closedAtMediaStop = conn.isClosed()
	}}

	errCh := make(chan error, 1)
	go func() { errCh <- u.runAfterInitial(ctx, cancel) }()
	waitFor(t, "active join", func() bool {
		return rep.Joined() == 1 && rep.RoomLive("room1") == 1 && rep.IsLive("user1")
	})

	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_SESSION_ENDED, "ended")
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("runAfterInitial: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not exit after SESSION_ENDED")
	}

	mu.Lock()
	gotOrder := append([]string(nil), order...)
	mu.Unlock()
	if len(gotOrder) != 2 || gotOrder[0] != "nats.close" || gotOrder[1] != "media.stop" {
		t.Fatalf("shutdown order = %v, want [nats.close media.stop]", gotOrder)
	}
	if liveAtMediaStop {
		t.Fatal("live accounting was not removed before media stop")
	}
	if !closedAtMediaStop {
		t.Fatal("NATS was not closed before media stop")
	}
	if rep.IsLive("user1") || rep.RoomLive("room1") != 0 {
		t.Fatalf("live user left after SESSION_ENDED: live=%d", rep.RoomLive("room1"))
	}
	if rep.Errors() != 0 {
		t.Fatalf("SESSION_ENDED shutdown recorded %d error kinds", rep.Errors())
	}
}

func TestNormalExpiryStopsMediaBeforeNATSDrain(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	var (
		mu    sync.Mutex
		order []string
	)
	record := func(event string) {
		mu.Lock()
		order = append(order, event)
		mu.Unlock()
	}
	conn := &fakeNATS{onPublish: initialResponder(u, false, true)}
	conn.onClose = func() { record("nats.close") }
	conn.onDrain = func() { record("nats.drain") }
	u.setConn(conn, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.cancel = cancel
	if err := u.initialHandshake(ctx); err != nil {
		t.Fatalf("initialHandshake: %v", err)
	}

	var liveAtMediaStop, closedAtMediaStop bool
	u.media = &fakeMedia{stop: func() {
		record("media.stop")
		liveAtMediaStop = rep.IsLive("user1")
		closedAtMediaStop = conn.isClosed()
	}}

	errCh := make(chan error, 1)
	go func() { errCh <- u.runAfterInitial(ctx, cancel) }()
	waitFor(t, "active join", func() bool {
		return rep.Joined() == 1 && rep.RoomLive("room1") == 1 && rep.IsLive("user1")
	})
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("runAfterInitial: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not exit on cancellation")
	}

	mu.Lock()
	gotOrder := append([]string(nil), order...)
	mu.Unlock()
	if len(gotOrder) != 2 || gotOrder[0] != "media.stop" || gotOrder[1] != "nats.drain" {
		t.Fatalf("shutdown order = %v, want [media.stop nats.drain]", gotOrder)
	}
	if !liveAtMediaStop {
		t.Fatal("live accounting should remain until normal run expiry drain")
	}
	if closedAtMediaStop {
		t.Fatal("NATS was closed before media stop on normal expiry")
	}
	if !conn.isDrained() {
		t.Fatal("normal expiry did not drain NATS")
	}
	if rep.Errors() != 0 {
		t.Fatalf("normal shutdown recorded %d error kinds", rep.Errors())
	}
}

func TestStartMediaCancelledContextDoesNotRecordNoServerData(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	u.p.MediaRole = media.RoleListen
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	u.startMedia(ctx)

	if rep.Errors() != 0 {
		t.Fatalf("cancelled startMedia recorded %d error kinds: %v", rep.Errors(), rep.Snapshot().Errors)
	}
	if u.media != nil {
		t.Fatal("cancelled startMedia must not start a media connection")
	}
}

type mediaStart struct {
	url, token string
	at         time.Time
}

func activeMediaResponder(u *runner, mediaReqCount *atomic.Int32) func(string, []byte) {
	return func(_ string, data []byte) {
		var req plugnmeet.NatsMsgClientToServer
		if err := proto.Unmarshal(data, &req); err != nil {
			return
		}
		switch req.GetEvent() {
		case plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST:
			b, _ := proto.Marshal(&plugnmeet.NatsMsgServerToClient{
				Event: plugnmeet.NatsMsgServerToClientEvents_RES_JOINED_USERS_LIST,
				Msg:   `{"chunk":0,"total":1,"users":[]}`,
			})
			u.onMsg(&nats.Msg{Subject: "_INBOX.room1.user1.events", Data: b})
		case plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA:
			if mediaReqCount != nil {
				mediaReqCount.Add(1)
			}
			b, _ := proto.Marshal(&plugnmeet.NatsMsgServerToClient{
				Event: plugnmeet.NatsMsgServerToClientEvents_RES_MEDIA_SERVER_DATA,
				Msg:   `{"url":"wss://media.test","token":"media-token"}`,
			})
			u.onMsg(&nats.Msg{Subject: "_INBOX.room1.user1.events", Data: b})
		}
	}
}

func TestVideoWaitingUserDefersMediaUntilSelfApproval(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	u.p.MediaRole = media.RoleVideo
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
		t.Fatal("expected video-role user to be waiting")
	}

	connectCh := make(chan transport.SessionConfig, 4)
	activeCh := make(chan *fakeNATS, 4)
	var activeMediaReqs atomic.Int32
	u.connect = func(cfg transport.SessionConfig) (natsConn, error) {
		connectCh <- cfg
		nc := &fakeNATS{onPublish: activeMediaResponder(u, &activeMediaReqs)}
		activeCh <- nc
		return nc, nil
	}

	var created, started atomic.Int32
	startedCh := make(chan mediaStart, 4)
	u.newMedia = func(url, token string) mediaConn {
		created.Add(1)
		return &fakeMedia{start: func(context.Context) error {
			started.Add(1)
			startedCh <- mediaStart{url: url, token: token, at: time.Now()}
			return nil
		}}
	}

	errCh := make(chan error, 1)
	go func() { errCh <- u.runAfterInitial(ctx, cancel) }()
	waitFor(t, "waiting PING", func() bool {
		return waitConn.events()[plugnmeet.NatsMsgClientToServerEvents_PING] > 0
	})
	time.Sleep(50 * time.Millisecond)

	if got := waitConn.events()[plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA]; got != 0 {
		t.Fatalf("waiting user sent %d media-server requests before approval", got)
	}
	select {
	case cfg := <-connectCh:
		t.Fatalf("waiting user reconnected before approval: token=%q", cfg.AccessToken)
	default:
	}
	if created.Load() != 0 || started.Load() != 0 {
		t.Fatalf("media created/started before approval: created=%d started=%d", created.Load(), started.Load())
	}
	if rep.Joined() != 0 || rep.RoomLive("room1") != 0 || rep.IsLive("user1") {
		t.Fatalf("waiting user counted live before approval: joined=%d live=%d", rep.Joined(), rep.RoomLive("room1"))
	}

	approvedAt := time.Now()
	deliverServer(t, u, plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE,
		metadataUpdateJSON(t, "user1", userMetadataJSON(t, false, false)))

	select {
	case <-connectCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for admission reconnect")
	}
	var activeConn *fakeNATS
	select {
	case activeConn = <-activeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out receiving active connection")
	}
	waitFor(t, "active join and media start", func() bool {
		return rep.Joined() == 1 && rep.RoomLive("room1") == 1 && rep.IsLive("user1") && started.Load() == 1
	})

	if got := activeMediaReqs.Load(); got != 1 {
		t.Fatalf("active media-server requests = %d, want 1", got)
	}
	if got := activeConn.events()[plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA]; got != 1 {
		t.Fatalf("active connection media-server requests = %d, want 1", got)
	}
	if got := waitConn.events()[plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA]; got != 0 {
		t.Fatalf("waiting connection media-server requests = %d, want 0", got)
	}
	if created.Load() != 1 || started.Load() != 1 {
		t.Fatalf("media created/started after approval = %d/%d, want 1/1", created.Load(), started.Load())
	}
	select {
	case st := <-startedCh:
		if st.url != "wss://media.test" || st.token != "media-token" {
			t.Fatalf("media start used url=%q token=%q", st.url, st.token)
		}
		if st.at.Before(approvedAt) {
			t.Fatalf("media started at %v before approval at %v", st.at, approvedAt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for media start")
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
	if rep.Errors() != 0 {
		t.Fatalf("unexpected errors: %v", rep.Snapshot().Errors)
	}
}

func TestNonWaitingVideoUserStartsMediaImmediately(t *testing.T) {
	rep := report.New()
	u := newWaitingTestRunner(rep)
	u.p.MediaRole = media.RoleVideo
	var mediaReqs atomic.Int32
	conn := &fakeNATS{}
	conn.onPublish = func(subject string, data []byte) {
		var req plugnmeet.NatsMsgClientToServer
		if err := proto.Unmarshal(data, &req); err != nil {
			return
		}
		if req.GetEvent() == plugnmeet.NatsMsgClientToServerEvents_REQ_INITIAL_DATA {
			initialResponder(u, false, false)(subject, data)
			return
		}
		activeMediaResponder(u, &mediaReqs)(subject, data)
	}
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
		t.Fatal("non-waiting video user entered waiting state")
	}

	var connectCalls atomic.Int32
	u.connect = func(transport.SessionConfig) (natsConn, error) {
		connectCalls.Add(1)
		return nil, errors.New("unexpected admission reconnect")
	}
	startedCh := make(chan mediaStart, 4)
	u.newMedia = func(url, token string) mediaConn {
		return &fakeMedia{start: func(context.Context) error {
			startedCh <- mediaStart{url: url, token: token, at: time.Now()}
			return nil
		}}
	}

	errCh := make(chan error, 1)
	go func() { errCh <- u.runAfterInitial(ctx, cancel) }()
	waitFor(t, "immediate active join", func() bool {
		return rep.Joined() == 1 && rep.RoomLive("room1") == 1 && rep.IsLive("user1")
	})
	select {
	case st := <-startedCh:
		if st.url != "wss://media.test" || st.token != "media-token" {
			t.Fatalf("media start used url=%q token=%q", st.url, st.token)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("non-waiting video user did not start media")
	}
	if got := connectCalls.Load(); got != 0 {
		t.Fatalf("non-waiting user triggered %d admission reconnects", got)
	}
	if got := mediaReqs.Load(); got != 1 {
		t.Fatalf("media-server requests = %d, want 1", got)
	}
	if got := conn.events()[plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA]; got != 1 {
		t.Fatalf("connection media-server requests = %d, want 1", got)
	}
	if u.waiting.Load() || rep.Waiting() != 0 {
		t.Fatalf("non-waiting user counted waiting: waiting=%v report=%d", u.waiting.Load(), rep.Waiting())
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
		t.Fatal("non-waiting shutdown should drain connection")
	}
	if rep.Errors() != 0 {
		t.Fatalf("unexpected errors: %v", rep.Snapshot().Errors)
	}
}
