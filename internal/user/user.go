package user

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mynaparrot/plugnmeet-loadtester/internal/media"
	"github.com/mynaparrot/plugnmeet-loadtester/internal/report"
	"github.com/mynaparrot/plugnmeet-loadtester/internal/transport"
	"github.com/mynaparrot/plugnmeet-protocol/plugnmeet"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Per-virtual-user lifecycle: run/initialHandshake/activeJoinSequence,
// steady-state timers, onMsg and its thin dispatch, publish helpers. Waiting-
// room admission reconnects before the active sequence. The action loops and
// the pnm-client shape map live in actions.go/chat.go/notepad.go/whiteboard.go/presence.go.

const (
	pingInterval       = 10 * time.Second
	onlineListInterval = 30 * time.Second
	renewInterval      = 3 * time.Minute
	usersListInterval  = 60 * time.Second
	maxConsecutiveMiss = 12
	initialDataTimeout = 15 * time.Second
	mediaDataWait      = 5 * time.Second // grace for the RES_MEDIA_SERVER_DATA reply
	usersListTimeout   = 30 * time.Second
)

// Features selects which ongoing action groups run (all default true;
// subtractive via --disable). The ambient protocol (join handshake, steady
// timers, join-time session-data fetches, USER_JOINED, visibility, quality,
// analytics) is deliberately never gated: a real client always performs it.
type Features struct {
	Chat       bool // public + private chat loops
	Whiteboard bool // presenter whiteboardLoop AND viewer pointerLoop
	Notepad    bool // presenter notepadUpdate loop
	Reactions  bool // reaction loop
	Hands      bool // raise/lower-hand loop
}

// DefaultFeatures returns all-true features.
func DefaultFeatures() Features {
	return Features{true, true, true, true, true}
}

// Params is what the engine hands each virtual user.
type Params struct {
	Http     *transport.Client
	RoomID   string
	UserID   string
	Name     string
	IsAdmin  bool
	Token    string
	Rep      *report.Collector
	Features Features
	// Idx is the per-room user index (0 = presenter, checked by run-rate table).
	Idx int
	// MediaRole is this user's per-cohort media role, derived by the engine
	// from the per-room user index. RoleCore = no LiveKit connection at all.
	// Non-core roles require the RES_MEDIA_SERVER_DATA join fetch.
	MediaRole media.Role
	// RunID is the engine run id; synthetic peer ids are
	// "lt-<RunID>-<rIdx>-<uIdx>", so this is what makes isSyntheticID work.
	RunID string
}

// Run executes the full user lifecycle and blocks until the run duration
// elapses (or a fatal per-user condition triggers an early close).
func Run(ctx context.Context, p Params) error {
	u := &runner{
		p:           p,
		token:       p.Token,
		chInit:      make(chan *plugnmeet.NatsInitialData, 4),
		chUL:        make(chan struct{}, 128),
		admittedCh:  make(chan struct{}),
		peerSet:     make(map[string]struct{}),
		peerWaiting: make(map[string]bool),
		seenKinds:   make(map[plugnmeet.NatsMsgServerToClientEvents]struct{}),
		joinedSeen:  make(map[string]struct{}),
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	u.cancel = cancel
	if err := u.run(runCtx, cancel); err != nil {
		return err
	}
	// The internal cancel fires on 12 consecutive missed pings or SESSION_ENDED;
	// for a normal expiry the parent ctx ends. In all cases run() drains cleanly.
	return u.runErr
}

var errSessionEnded = errors.New("session ended")

// natsConn is the connection surface used by the runner; *nats.Conn implements it.
type natsConn interface {
	Publish(subject string, data []byte) error
	Subscribe(subject string, handler nats.MsgHandler) (*nats.Subscription, error)
	Flush() error
	Drain() error
	Close()
}

type connectFunc func(transport.SessionConfig) (natsConn, error)

// mediaConn is the per-user media connection surface; *media.Connection
// implements it.
type mediaConn interface {
	Start(ctx context.Context) error
	Stop()
}

type runner struct {
	p Params

	connMu  sync.RWMutex
	conn    natsConn
	roomSub *nats.Subscription
	connect connectFunc
	// connEpoch invalidates reconnect callbacks from a replaced connection.
	connEpoch atomic.Uint64

	msgMu sync.Mutex // serializes onMsg across a connection replacement window

	cfg transport.SessionConfig

	// media connection state (set once by startMedia)
	media mediaConn
	// newMedia is a test seam for constructing the media connection.
	newMedia func(url, token string) mediaConn

	idSeq atomic.Uint64 // msg id counter (atomic: send() is called from concurrent action goroutines)
	mu    sync.Mutex
	token string

	// waiting-room state (admission is signalled from onMsg).
	cancel             context.CancelFunc
	sessionEnded       atomic.Bool
	waiting            atomic.Bool
	selfMetaKnown      atomic.Bool // a self USER_METADATA_UPDATE was processed
	selfWaitForApprove atomic.Bool // latest self wait_for_approval value
	admittedCh         chan struct{}
	admitOnce          sync.Once
	keepaliveOnce      sync.Once
	peerWaiting        map[string]bool // guarded by mu (excluded from sync/peer selection)

	// ping correlation (all guarded by mu)
	lastPingSent time.Time
	lastPongAt   time.Time
	consecMissed int
	renewSent    time.Time
	onlineSent   time.Time

	// media connection data from RES_MEDIA_SERVER_DATA (guarded by mu;
	// written by onMsg — read once after activeJoinSequence to start the
	// media connection).
	mediaURL   string
	mediaToken string

	// ulSent/ulNext pair THIS user's outstanding REQ_JOINED_USERS_LIST with
	// its own RES_JOINED_USERS_LIST chunks; unsolicited broadcast lists never
	// enter the usersList latency series (still census-counted).
	ulSent  time.Time
	ulNext  int
	donorID string
	donorAt uint64
	peers   []string            // other user ids seen in users-list chunks
	peerSet map[string]struct{} // membership mirror: dedupe peers on append

	// chatSeen gates the FirstSeen("chat") report to the first message only.
	// Race-safe as a plain bool: nats.go invokes all subscription handlers of
	// one conn from a single serial dispatcher goroutine.
	chatSeen bool

	// env is the reused decode envelope (value type, only via &u.env), touched
	// only from onMsg (serialized by nats.go's subscription dispatcher).
	env plugnmeet.NatsMsgServerToClient

	// seenKinds caches already-FirstSeen-reported event kinds (onMsg is the
	// only writer; serial dispatch makes the plain map race-safe).
	seenKinds map[plugnmeet.NatsMsgServerToClientEvents]struct{}

	// USER_JOINED latency-sample dedup key "<userId>|<joinedAtMillis>":
	// joinedAt keeps genuine rejoins while skipping re-announcement copies;
	// the Received census still counts every delivery.
	joinedSeen map[string]struct{}

	// action state (guarded by mu)
	visHidden bool // last visibility toggle value

	// realUserSeen is the STICKY hybrid-safety flag: once set (a real, i.e.
	// non-synthetic user observed among known peers) hybrid-safe minimal yjs
	// payloads are used for the rest of the run, never the random corpus.
	realUserSeen atomic.Bool

	// donor chat history for REQ_PUBLIC_CHAT_DATA replies (guarded by mu,
	// bounded at maxChatHistory entries)
	chatHist []*plugnmeet.ChatMessage

	chInit chan *plugnmeet.NatsInitialData
	chUL   chan struct{}

	// selfPresenter is this user's presenter truth
	// (gated action loops read isPresenter()).
	selfPresenter atomic.Bool

	runErr error // set only on ping-dead early close
}

// isPresenter reports whether the server currently marks this user presenter.
func (u *runner) isPresenter() bool { return u.selfPresenter.Load() }

func (u *runner) err(kind string, err error) error {
	u.p.Rep.AddError(kind)
	return fmt.Errorf("%s: %w", kind, err)
}

// errNote reports a decode failure with its truncated error text via AddError.
// recordServerStampLatency records the only server-stamped latency series
// (delivery.userJoined, sample = localNow − joinedAt): the measured clock
// offset is subtracted (clamped at 0) only when |offset|>2000ms — below that
// the 1s HTTP-Date granularity would only degrade honest samples.
func (u *runner) recordServerStampLatency(kind string, serverMillis int64) {
	sample := time.Since(time.UnixMilli(serverMillis))
	if off, ok := u.p.Rep.ClockOffsetMs(); ok && abs(off) > 2000 {
		if corrected := sample - time.Duration(off)*time.Millisecond; corrected > 0 {
			sample = corrected
		} else {
			sample = 0
		}
	}
	u.p.Rep.Record(kind, sample)
}

func abs(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

func (u *runner) errNote(kind string, err error) {
	const max = 200
	msg := err.Error()
	if len(msg) > max {
		msg = msg[:max]
	}
	u.p.Rep.AddError(kind + ": " + msg)
}

func (u *runner) run(ctx context.Context, cancel context.CancelFunc) error {
	r := u.p.Rep

	// b: verifyToken
	t0 := time.Now()
	vt, terr := u.p.Http.VerifyToken(u.p.Token)
	if terr != nil {
		return u.err("verifyToken", terr)
	}
	if !vt.GetStatus() {
		return u.err("verifyToken.rejected", fmt.Errorf("%s", vt.GetMsg()))
	}
	r.Record("verifyToken", time.Since(t0))

	natsURL, nerr := deriveNatsURL(vt.GetNatsWsUrls())
	if nerr != nil {
		return u.err("natsUrl", nerr)
	}
	u.cfg = transport.SessionConfig{
		ServerURL:      u.p.Http.ServerURL,
		ApiKey:         u.p.Http.ApiKey,
		ApiSecret:      u.p.Http.ApiSecret,
		AccessToken:    u.p.Token,
		NatsWsUrls:     []string{natsURL},
		RoomID:         vt.GetRoomId(),
		UserID:         vt.GetUserId(),
		RoomStreamName: vt.GetRoomStreamName(),
		Subjects:       vt.GetNatsSubjects(),
	}
	if u.cfg.Subjects == nil || u.cfg.RoomID == "" || u.cfg.UserID == "" {
		return u.err("verifyToken.incomplete", fmt.Errorf("subjects/room/user empty"))
	}

	// c: connect + room-event subscription
	t0 = time.Now()
	conn, cerr := u.dialNats(u.cfg)
	if cerr != nil {
		return u.err("connect", cerr)
	}
	r.Record("connect", time.Since(t0))

	roomSub, aerr := u.subscribePrivateOn(conn)
	if aerr != nil {
		_ = conn.Drain()
		return u.err("attachConsumer", aerr)
	}
	u.setConn(conn, roomSub)

	if jerr := u.initialHandshake(ctx); jerr != nil {
		u.closeConn()
		if errors.Is(jerr, errSessionEnded) {
			return nil
		}
		return jerr
	}
	return u.runAfterInitial(ctx, cancel)
}

func (u *runner) currentToken() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.token
}

func (u *runner) dialNats(cfg transport.SessionConfig) (natsConn, error) {
	epoch := u.connEpoch.Add(1)
	cfg.TokenHandler = u.currentToken
	cfg.OnReconnect = func() {
		// A replaced/draining connection must not add artificial reconnects.
		if u.connEpoch.Load() == epoch {
			u.p.Rep.AddReconnect()
		}
	}
	if u.connect != nil {
		return u.connect(cfg)
	}
	conn, err := transport.ConnectNats(cfg)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func (u *runner) subscribePrivateOn(conn natsConn) (*nats.Subscription, error) {
	return transport.SubscribeUserRoomEvents(conn, u.cfg, u.onMsg)
}

func (u *runner) setConn(conn natsConn, sub *nats.Subscription) {
	u.connMu.Lock()
	u.conn = conn
	u.roomSub = sub
	u.connMu.Unlock()
}

func (u *runner) swapConn(conn natsConn, sub *nats.Subscription) natsConn {
	u.connMu.Lock()
	old := u.conn
	u.conn = conn
	u.roomSub = sub
	u.connMu.Unlock()
	return old
}

func (u *runner) closeConn() {
	u.connMu.Lock()
	conn := u.conn
	sub := u.roomSub
	u.conn = nil
	u.roomSub = nil
	u.connMu.Unlock()
	if sub != nil {
		_ = sub.Unsubscribe()
	}
	if conn != nil {
		if u.sessionEnded.Load() {
			conn.Close()
		} else {
			_ = conn.Drain()
		}
	}
}

func (u *runner) publish(subject string, data []byte) error {
	u.connMu.RLock()
	defer u.connMu.RUnlock()
	if u.conn == nil {
		return nats.ErrConnectionClosed
	}
	return u.conn.Publish(subject, data)
}

func (u *runner) subscribeChannel(subject string, handler nats.MsgHandler) error {
	u.connMu.RLock()
	defer u.connMu.RUnlock()
	if u.conn == nil {
		return nats.ErrConnectionClosed
	}
	_, err := u.conn.Subscribe(subject, handler)
	return err
}

// runAfterInitial either waits for waiting-room approval before activating, or
// activates immediately for a regular room. It owns cleanup of the connection.
func (u *runner) runAfterInitial(ctx context.Context, cancel context.CancelFunc) error {
	defer u.p.Rep.RemoveWaiting(u.cfg.UserID)
	if u.sessionEnded.Load() || ctx.Err() != nil {
		u.closeConn()
		return nil
	}
	if u.waiting.Load() {
		admitted, err := u.waitForAdmission(ctx, cancel)
		if err != nil {
			u.closeConn()
			return err
		}
		if !admitted {
			u.closeConn()
			return nil
		}
		if u.sessionEnded.Load() || ctx.Err() != nil {
			u.closeConn()
			return nil
		}
	}

	if err := u.activate(ctx, cancel); err != nil {
		u.closeConn()
		if errors.Is(err, errSessionEnded) {
			return nil
		}
		return err
	}

	// Run-window expiry (or internal cancel): stop the media connection BEFORE
	// unsubscribing/draining — the shutdownGrace window keeps the room-event
	// subscription attached so departure broadcasts are recorded. SESSION_ENDED
	// is different: the server has already removed the user, so close NATS
	// immediately to avoid artificial reconnect attempts during the media tail.
	<-ctx.Done()
	if u.sessionEnded.Load() {
		u.closeConn()
		u.p.Rep.RemoveLive(u.cfg.UserID)
		u.stopMedia()
		return nil
	}
	u.stopMedia()
	if u.runErr != nil {
		u.p.Rep.RemoveLive(u.cfg.UserID)
	}
	u.closeConn()
	return nil
}

// waitForAdmission keeps only the waiting-room keepalives running until the
// user is approved, session-ended, or cancelled. On approval it replaces the
// restricted waiting connection with a fresh one authenticated with the latest
// renewed token.
func (u *runner) waitForAdmission(ctx context.Context, cancel context.CancelFunc) (bool, error) {
	u.startKeepalive(ctx, cancel)
	select {
	case <-ctx.Done():
		return false, nil
	case <-u.admittedCh:
	}
	u.p.Rep.RemoveWaiting(u.cfg.UserID)
	if u.sessionEnded.Load() || ctx.Err() != nil {
		return false, nil
	}
	if err := u.reconnectForAdmission(ctx); err != nil {
		return false, err
	}
	if u.sessionEnded.Load() || ctx.Err() != nil {
		return false, nil
	}
	u.waiting.Store(false)
	return true, nil
}

func (u *runner) reconnectForAdmission(ctx context.Context) error {
	cfg := u.cfg
	cfg.AccessToken = u.currentToken()

	newConn, err := u.dialNats(cfg)
	if err != nil {
		return u.err("admission.connect", err)
	}
	newSub, aerr := u.subscribePrivateOn(newConn)
	if aerr != nil {
		newConn.Close()
		return u.err("admission.attachConsumer", aerr)
	}
	if u.sessionEnded.Load() || ctx.Err() != nil {
		if newSub != nil {
			_ = newSub.Unsubscribe()
		}
		newConn.Close()
		return nil
	}
	old := u.swapConn(newConn, newSub)
	if old != nil {
		old.Close()
	}
	return nil
}

func (u *runner) activate(ctx context.Context, cancel context.CancelFunc) error {
	if err := u.activeJoinSequence(ctx); err != nil {
		return err
	}
	u.p.Rep.AddJoined(u.p.RoomID, u.cfg.UserID)

	// Media connection: started right after the active join sequence when
	// --media is on and RES_MEDIA_SERVER_DATA delivered a LiveKit url+token.
	u.startMedia(ctx)
	u.startSteadyState(ctx, cancel)
	u.startActions(ctx)
	return nil
}

// startMedia starts the user's LiveKit media connection per its media role
// (core = none). Non-core roles poll briefly for the captured
// RES_MEDIA_SERVER_DATA url+token; the join runs on its own goroutine.
func (u *runner) startMedia(ctx context.Context) {
	if u.p.MediaRole == media.RoleCore {
		return
	}

	// The RES_MEDIA_SERVER_DATA reply may still be in flight when the join
	// sequence returns; poll briefly for the captured url+token.
	deadline := time.Now().Add(mediaDataWait)
	var url, token string
	for {
		u.mu.Lock()
		url, token = u.mediaURL, u.mediaToken
		u.mu.Unlock()
		if url != "" && token != "" {
			break
		}
		if ctx.Err() != nil {
			return // cancellation is not a media-data timeout
		}
		if time.Now().After(deadline) {
			u.p.Rep.AddError("media.noServerData")
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
	var conn mediaConn
	if u.newMedia != nil {
		conn = u.newMedia(url, token)
	} else {
		conn = &media.Connection{
			Mode:     u.p.MediaRole.Mode(),
			URL:      url,
			Token:    token,
			RoomName: u.p.RoomID,
			Label:    u.cfg.UserID,
			Report:   u.p.Rep,
		}
	}
	u.media = conn
	go func() {
		if err := conn.Start(ctx); err != nil {
			if ctx.Err() == nil { // abort-at-close is not an error
				msg := err.Error()
				if len(msg) > 200 {
					msg = msg[:200]
				}
				u.p.Rep.AddError("media.join: " + msg)
			}
		}
	}()
}

// stopMedia stops the media connection (no-op when disabled).
func (u *runner) stopMedia() {
	if u.media != nil {
		u.media.Stop()
	}
}

// deriveNatsURL takes the first nats_ws_urls entry returned by verifyToken
// and rewrites the scheme http→ws / https→wss (mirrors the web client).
func deriveNatsURL(urls []string) (string, error) {
	if len(urls) == 0 || urls[0] == "" {
		return "", fmt.Errorf("no nats_ws_urls in verifyToken response")
	}
	s := urls[0]
	switch {
	case strings.HasPrefix(s, "https://"):
		return "wss://" + s[len("https://"):], nil
	case strings.HasPrefix(s, "http://"):
		return "ws://" + s[len("http://"):], nil
	default:
		return "", fmt.Errorf("unexpected nats url scheme: %s", s)
	}
}

// send publishes a typed NatsMsgClientToServer envelope.
func (u *runner) send(subject string, ev plugnmeet.NatsMsgClientToServerEvents, msg string, binMsg []byte) error {
	id := u.idSeq.Add(1)
	b, err := proto.Marshal(&plugnmeet.NatsMsgClientToServer{
		Id:     fmt.Sprintf("lt-%d", id),
		Event:  ev,
		Msg:    msg,
		BinMsg: binMsg,
	})
	if err != nil {
		return err
	}
	return u.publish(subject, b)
}

// rawPublish publishes a live-event payload that is already wire-format proto
// (no NatsMsgClientToServer envelope) — used on chat.{roomId} and
// dataChannel.{roomId}.
func (u *runner) rawPublish(subject string, bin []byte) error {
	return u.publish(subject, bin)
}

func (u *runner) chatSubject() string {
	return fmt.Sprintf("%s.%s", u.cfg.Subjects.GetChat(), u.cfg.RoomID)
}

func (u *runner) dataChannelSubject() string {
	return fmt.Sprintf("%s.%s", u.cfg.Subjects.GetDataChannel(), u.cfg.RoomID)
}

// sendPrivate delivers binMsg on REQ_PRIVATE_DATA_DELIVERY to a single peer
// (same envelope machinery as activeJoinSequence step h). kind is
// PrivateDataDelivery.type (string, e.g. "CHAT" or a DataMsgBodyType name).
func (u *runner) sendPrivate(to string, kind string, bin []byte) error {
	header, err := protojson.Marshal(&plugnmeet.PrivateDataDelivery{
		ToUserId:     to,
		EchoToSender: false,
		Type:         kind,
	})
	if err != nil {
		return err
	}
	serr := u.send(u.jsWorkerSubject(), plugnmeet.NatsMsgClientToServerEvents_REQ_PRIVATE_DATA_DELIVERY, string(header), bin)
	if serr == nil {
		u.p.Rep.Sent(plugnmeet.NatsMsgClientToServerEvents_REQ_PRIVATE_DATA_DELIVERY.String())
	}
	return serr
}

// pickPeer returns a random approved other user id from the last users-list
// chunks, "" if there is no eligible peer.
func (u *runner) pickPeer() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	eligible := make([]string, 0, len(u.peers))
	for _, id := range u.peers {
		if !u.peerWaiting[id] {
			eligible = append(eligible, id)
		}
	}
	if len(eligible) == 0 {
		return ""
	}
	return eligible[rand.Intn(len(eligible))]
}

func (u *runner) jsWorkerSubject() string {
	return fmt.Sprintf("%s.%s.%s", u.cfg.Subjects.SystemJsWorker, u.cfg.RoomID, u.cfg.UserID)
}

func (u *runner) coreWorkerSubject() string {
	return fmt.Sprintf("%s.%s.%s", u.cfg.Subjects.SystemCoreWorker, u.cfg.RoomID, u.cfg.UserID)
}

// initialHandshake requests initial data and decodes the initial self metadata
// to decide whether the user must wait in the lobby before active room setup.
func (u *runner) initialHandshake(ctx context.Context) error {
	r := u.p.Rep
	t0 := time.Now()
	if serr := u.send(u.jsWorkerSubject(), plugnmeet.NatsMsgClientToServerEvents_REQ_INITIAL_DATA, "", nil); serr != nil {
		return u.err("send.initialData", serr)
	}
	r.Sent(plugnmeet.NatsMsgClientToServerEvents_REQ_INITIAL_DATA.String())
	var initial *plugnmeet.NatsInitialData
	select {
	case initial = <-u.chInit:
	case <-ctx.Done():
		if u.sessionEnded.Load() {
			return errSessionEnded
		}
		return u.err("initialData.aborted", ctx.Err())
	case <-time.After(initialDataTimeout):
		return u.err("initialData.timeout", fmt.Errorf("no RES_INITIAL_DATA in 15s"))
	}
	r.Record("initialData", time.Since(t0))

	lu := initial.GetLocalUser()
	if lu == nil {
		return u.err("initialData.localUserMissing", errors.New("RES_INITIAL_DATA has no local_user"))
	}
	u.selfPresenter.Store(lu.GetIsPresenter())
	md, merr := parseUserMetadata(lu.GetMetadata())
	if merr != nil {
		return u.err("initialData.metadata.decode", merr)
	}
	if md.GetWaitForApproval() {
		u.waiting.Store(true)
		r.AddWaiting(u.p.RoomID, u.cfg.UserID)
		// An approval update may already have arrived before initial data.
		if u.selfMetaKnown.Load() && !u.selfWaitForApprove.Load() {
			u.signalAdmitted()
		}
	}
	return nil
}

// activeJoinSequence performs the pnm-client active join order after initial
// data (and after the waiting-room admission reconnect when applicable).
func (u *runner) activeJoinSequence(ctx context.Context) error {
	subjs := u.cfg.Subjects
	roomID := u.cfg.RoomID
	r := u.p.Rep

	// e: REQ_JOINED_USERS_LIST (chunked)
	u.mu.Lock()
	u.ulSent = time.Now()
	u.ulNext = 0
	u.mu.Unlock()
	if serr := u.send(u.jsWorkerSubject(), plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST, "", nil); serr != nil {
		return u.err("send.usersList", serr)
	}
	r.Sent(plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST.String())
	select {
	case <-u.chUL: // join complete only at chunk == total-1 (signalled in onUsersList)
	case <-ctx.Done():
		if u.sessionEnded.Load() {
			return errSessionEnded
		}
		return u.err("usersList.aborted", ctx.Err())
	case <-time.After(usersListTimeout):
		return u.err("usersList.timeout", fmt.Errorf("users list incomplete in 30s"))
	}
	// The usersList latency sample is recorded by the onUsersList pairing;
	// an unsolicited completion only wakes the join flow.

	// f: REQ_MEDIA_SERVER_DATA — send and ignore the reply.
	if serr := u.send(u.jsWorkerSubject(), plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA, "", nil); serr != nil {
		return u.err("send.mediaServerData", serr)
	}
	r.Sent(plugnmeet.NatsMsgClientToServerEvents_REQ_MEDIA_SERVER_DATA.String())

	// g: core subscriptions (templates from res.nats_subjects).
	tpls := map[string]string{
		subjs.Chat:         "chat",
		subjs.Whiteboard:   "whiteboard",
		subjs.DataChannel:  "dataChannel",
		subjs.SystemPublic: "sysPublic",
	}
	for tpl, name := range tpls {
		subject := fmt.Sprintf("%s.%s", tpl, roomID)
		u.p.Rep.FirstSeen("subscriptions."+name, subject) // arrival-subject evidence
		var handler func(*nats.Msg)
		switch name {
		case "chat":
			handler = u.onChatSub
		case "whiteboard":
			handler = u.onWhiteboardSub
		case "dataChannel":
			handler = u.onDataChannelSub
		default:
			handler = func(_ *nats.Msg) { r.CoreRxAdd(1) } // sysPublic stays count-only
		}
		if serr := u.subscribeChannel(subject, handler); serr != nil {
			return u.err("subscribe."+name, serr)
		}
	}

	// g2: join additions — session data (whiteboard + notepad, plain and
	// dedup ("~d") variants) and a notepad sync request to the donor.
	for _, sd := range []struct {
		dt  plugnmeet.SessionDataType
		key string
	}{
		{plugnmeet.SessionDataType_SESSION_DATA_TYPE_WHITEBOARD, "default_1"},
		{plugnmeet.SessionDataType_SESSION_DATA_TYPE_WHITEBOARD, "default_1~d"},
		{plugnmeet.SessionDataType_SESSION_DATA_TYPE_NOTEPAD, "snapshot"},
		{plugnmeet.SessionDataType_SESSION_DATA_TYPE_NOTEPAD, "snapshot~d"},
	} {
		if serr := u.sessionDataFetchRequest(sd.dt, sd.key); serr != nil {
			return u.err("send.sessionDataFetch", serr)
		}
	}
	if donor := u.pickDonor(); donor != "" {
		if serr := u.notepadSyncRequest(donor); serr != nil {
			return u.err("send.notepadSyncRequest", serr)
		}
	}

	// Join-time whiteboard sync request: same always-on protocol spot as the
	// notepad sync (ungated by --disable whiteboard). Deliberately WITHOUT:
	// the join-bootstrap donor form (we are the requester here), the 2s/
	// 3-attempt sendSyncRequest retry loop, and reverse-sync.
	for _, peer := range u.syncTargets() {
		if serr := u.whiteboardSyncRequest(peer); serr != nil {
			return u.err("send.whiteboardSyncRequest", serr)
		}
	}

	// h: REQ_PUBLIC_CHAT_DATA private delivery to the earliest-joined peer.
	if donor := u.pickDonor(); donor != "" {
		bin, berr := proto.Marshal(&plugnmeet.DataChannelMessage{
			Type: plugnmeet.DataMsgBodyType_REQ_PUBLIC_CHAT_DATA,
		})
		if berr != nil {
			return u.err("marshal.dataChannelMsg", berr)
		}
		if serr := u.sendPrivate(donor, plugnmeet.DataMsgBodyType_REQ_PUBLIC_CHAT_DATA.String(), bin); serr != nil {
			return u.err("send.privateDelivery", serr)
		}
	}
	return nil
}

// pickDonor returns the user id of the earliest-joined OTHER user
// (REQ_PUBLIC_CHAT_DATA donor), "" if there is no peer.
func (u *runner) pickDonor() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.peerWaiting[u.donorID] {
		return ""
	}
	return u.donorID
}

// isSyntheticID reports whether id matches the engine's synthetic
// user-id format "lt-<RunID>-<rIdx>-<uIdx>".
func (u *runner) isSyntheticID(id string) bool {
	return strings.HasPrefix(id, "lt-"+u.p.RunID+"-")
}

// anyRealUser reports whether any real (non-synthetic) user was seen; the
// sticky hybrid-safety flag forces minimal VALID yjs payloads from then on.
func (u *runner) anyRealUser() bool {
	if u.realUserSeen.Load() {
		return true
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	for _, id := range u.peers {
		if !u.isSyntheticID(id) {
			u.realUserSeen.Store(true)
			return true
		}
	}
	return false
}

// syncTargets picks up to 3 targets for the join-time whiteboard sync
// request (donor first, then peers in arrival order — a simplified
// getSyncRequestTargets without per-peer admin/presenter tracking).
func (u *runner) syncTargets() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	seen := map[string]bool{u.cfg.UserID: true}
	out := make([]string, 0, 3)
	add := func(id string) {
		if id == "" || seen[id] || u.peerWaiting[id] {
			return
		}
		seen[id] = true
		out = append(out, id)
	}
	add(u.donorID)
	for _, p := range u.peers {
		if len(out) >= 3 {
			break
		}
		add(p)
	}
	return out
}

// startSteadyState launches keepalive and active-room timers once. Waiting
// users only get startKeepalive; active timers start after admission.
func (u *runner) startSteadyState(ctx context.Context, cancel context.CancelFunc) {
	u.startKeepalive(ctx, cancel)
	go u.periodic(ctx, onlineListInterval, "onlineList", u.sendOnlineList)
	go u.periodic(ctx, usersListInterval, "reconcile", u.sendUsersList)
}

func (u *runner) startKeepalive(ctx context.Context, cancel context.CancelFunc) {
	u.keepaliveOnce.Do(func() {
		go u.pingLoop(ctx, cancel)
		go u.periodic(ctx, renewInterval, "renew", u.sendRenew)
	})
}

type periodicFn func() error

func (u *runner) periodic(ctx context.Context, every time.Duration, name string, fn periodicFn) {
	// first tick follows the interval; the join sequence already fired the initial requests
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := fn(); err != nil {
				u.p.Rep.AddError("send." + name)
			}
		}
	}
}

func (u *runner) sendUsersList() error {
	// arm the request pairing for this reconciliation round
	u.mu.Lock()
	u.ulSent = time.Now()
	u.ulNext = 0
	u.mu.Unlock()
	if err := u.send(u.jsWorkerSubject(), plugnmeet.NatsMsgClientToServerEvents_REQ_JOINED_USERS_LIST, "", nil); err != nil {
		return err
	}
	return nil
}

func (u *runner) sendOnlineList() error {
	u.mu.Lock()
	u.onlineSent = time.Now()
	u.mu.Unlock()
	serr := u.send(u.coreWorkerSubject(), plugnmeet.NatsMsgClientToServerEvents_REQ_ONLINE_USERS_LIST, "", nil)
	if serr == nil {
		u.p.Rep.Sent(plugnmeet.NatsMsgClientToServerEvents_REQ_ONLINE_USERS_LIST.String())
	}
	return serr
}

func (u *runner) sendRenew() error {
	u.mu.Lock()
	u.renewSent = time.Now()
	tok := u.token
	u.mu.Unlock()
	serr := u.send(u.jsWorkerSubject(), plugnmeet.NatsMsgClientToServerEvents_REQ_RENEW_PNM_TOKEN, tok, nil)
	if serr == nil {
		u.p.Rep.Sent(plugnmeet.NatsMsgClientToServerEvents_REQ_RENEW_PNM_TOKEN.String())
	}
	return serr
}

func (u *runner) sendPing() error {
	u.mu.Lock()
	u.lastPingSent = time.Now()
	u.mu.Unlock()
	serr := u.send(u.coreWorkerSubject(), plugnmeet.NatsMsgClientToServerEvents_PING, "", nil)
	if serr == nil {
		u.p.Rep.Sent(plugnmeet.NatsMsgClientToServerEvents_PING.String())
	}
	return serr
}

// pingLoop: PING immediately then every 10s; ≥12 consecutive ticks without
// PONG end the session (counted as an error).
func (u *runner) pingLoop(ctx context.Context, cancel context.CancelFunc) {
	if err := u.sendPing(); err != nil {
		cancel()
		return
	}
	t := time.NewTicker(pingInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			u.mu.Lock()
			missed := u.lastPongAt.Before(u.lastPingSent)
			if missed {
				u.consecMissed++
			}
			u.p.Rep.PingMissed(btoi(missed))
			tooMany := u.consecMissed >= maxConsecutiveMiss
			u.mu.Unlock()
			if tooMany {
				u.p.Rep.AddError("user.ended.pingsMissed")
				u.runErr = fmt.Errorf("12+ consecutive missed pings")
				cancel()
				return
			}
			if err := u.sendPing(); err != nil {
				cancel()
				return
			}
		}
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// parseUserMetadata decodes the protojson UserMetadata stored in a user's
// metadata string. Empty metadata is the default (zero) metadata.
func parseUserMetadata(raw string) (*plugnmeet.UserMetadata, error) {
	md := new(plugnmeet.UserMetadata)
	if raw == "" {
		return md, nil
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal([]byte(raw), md); err != nil {
		return nil, err
	}
	return md, nil
}

func (u *runner) signalAdmitted() {
	if !u.waiting.Load() || u.admittedCh == nil {
		return
	}
	u.admitOnce.Do(func() { close(u.admittedCh) })
}

func (u *runner) notePeerWaiting(userID string, waiting bool) {
	if userID == "" {
		return
	}
	u.mu.Lock()
	if waiting {
		if u.peerWaiting == nil {
			u.peerWaiting = make(map[string]bool)
		}
		u.peerWaiting[userID] = true
	} else if u.peerWaiting != nil {
		delete(u.peerWaiting, userID)
	}
	u.mu.Unlock()
}

// onMsg: decode the server envelope and dispatch by event.
func (u *runner) onMsg(m *nats.Msg) {
	// A single dispatcher serializes one NATS connection; during a waiting
	// reconnect the old and new connections briefly overlap, so serialize here.
	u.msgMu.Lock()
	defer u.msgMu.Unlock()

	r := u.p.Rep
	// Envelope reuse: proto.Unmarshal merges, so Reset first. Safe because
	// every dispatcher decodes its own fresh sub-message, responder goroutines
	// capture only extracted scalars (never proto pointers), and msgMu
	// serializes dispatch across connections.
	proto.Reset(&u.env)
	if err := proto.Unmarshal(m.Data, &u.env); err != nil {
		r.AddError("badEnvelope")
		return
	}
	ev := u.env.GetEvent()
	r.Received(ev.String())
	r.MsgRxAdd(1)

	// FirstSeen once per event kind per runner (the collector is set-once;
	// caching avoids rebuilding the key string per message).
	if _, seen := u.seenKinds[ev]; !seen {
		u.seenKinds[ev] = struct{}{}
		u.p.Rep.FirstSeen("event."+ev.String(), m.Subject)
	}

	switch ev {
	case plugnmeet.NatsMsgServerToClientEvents_USER_JOINED:
		// MSG = protojson NatsKvUserInfo — regular latency series: server
		// broadcast arrival time vs the user's JoinedAt timestamp (joinedAt).
		ui := new(plugnmeet.NatsKvUserInfo)
		if err := protojson.Unmarshal([]byte(u.env.GetMsg()), ui); err != nil {
			u.errNote("userJoined.decode", err)
			return
		}
		// Latency sample recorded only for the first receipt of each
		// (userId, joinedAt) pair (dedup key above).
		jkey := fmt.Sprintf("%s|%d", ui.GetUserId(), ui.GetJoinedAt())
		u.mu.Lock()
		_, seenJoin := u.joinedSeen[jkey]
		u.joinedSeen[jkey] = struct{}{}
		u.mu.Unlock()
		if !seenJoin {
			u.recordServerStampLatency("delivery.userJoined", int64(ui.GetJoinedAt()))
		}
		// presenter truth: a joiner may arrive with the auto-claim (or, in
		// pre-active rooms, already holding presenter).
		if ui.GetUserId() == u.cfg.UserID {
			u.selfPresenter.Store(ui.GetIsPresenter())
		}

	// census for this event still counted by the top-level Received above.
	case plugnmeet.NatsMsgServerToClientEvents_USER_METADATA_UPDATE:
		// MSG = protojson NatsUserMetadataUpdate; Metadata holds protojson
		// UserMetadata. Self waitForApproval=false is the waiting-room admission.
		upd := new(plugnmeet.NatsUserMetadataUpdate)
		if uerr := protojson.Unmarshal([]byte(u.env.GetMsg()), upd); uerr != nil {
			u.errNote("userMetadata.decode", uerr)
			return
		}
		md, merr := parseUserMetadata(upd.GetMetadata())
		if merr != nil {
			u.errNote("userMetadata.metadata.decode", merr)
			return
		}
		if upd.GetUserId() == u.cfg.UserID {
			u.selfPresenter.Store(md.GetIsPresenter())
			u.selfWaitForApprove.Store(md.GetWaitForApproval())
			u.selfMetaKnown.Store(true)
			if !md.GetWaitForApproval() {
				u.signalAdmitted()
			}
		} else {
			u.notePeerWaiting(upd.GetUserId(), md.GetWaitForApproval())
		}

	case plugnmeet.NatsMsgServerToClientEvents_USER_DISCONNECTED,
		plugnmeet.NatsMsgServerToClientEvents_USER_OFFLINE:
		// Leave-signal receipts for the churn kinds (USER_DISCONNECTED →
		// leaveDetect, USER_OFFLINE → leaveOffline, ~5s server consumer-grace).
		ul := new(plugnmeet.NatsKvUserInfo)
		if err := protojson.Unmarshal([]byte(u.env.GetMsg()), ul); err != nil {
			u.errNote("userLeave.decode", err)
			return
		}
		switch ev {
		case plugnmeet.NatsMsgServerToClientEvents_USER_DISCONNECTED:
			r.RecordRecv("leaveDetect", ul.GetUserId(), time.Now())
		case plugnmeet.NatsMsgServerToClientEvents_USER_OFFLINE:
			r.RecordRecv("leaveOffline", ul.GetUserId(), time.Now())
		}

	case plugnmeet.NatsMsgServerToClientEvents_DELIVERY_PRIVATE_DATA:
		if u.waiting.Load() {
			return
		}
		u.onPrivateDelivery(&u.env)

	case plugnmeet.NatsMsgServerToClientEvents_SESSION_ENDED:
		// Normal server-side termination (removed/room ended), not a failure.
		u.sessionEnded.Store(true)
		if u.cancel != nil {
			u.cancel()
		}

	case plugnmeet.NatsMsgServerToClientEvents_RES_INITIAL_DATA:
		init := new(plugnmeet.NatsInitialData)
		if err := protojson.Unmarshal([]byte(u.env.GetMsg()), init); err != nil {
			u.errNote("initialData.decode", err)
			return
		}
		// presenter truth: self-claim from the initial-data snapshot
		if lu := init.GetLocalUser(); lu != nil && lu.GetIsPresenter() {
			u.selfPresenter.Store(true)
		}
		select {
		case u.chInit <- init:
		default:
		}

	case plugnmeet.NatsMsgServerToClientEvents_RES_MEDIA_SERVER_DATA:
		// REQ_MEDIA_SERVER_DATA reply (protojson MediaServerConnInfo) — not
		// decoded at all in core mode or while waiting in the lobby.
		if u.waiting.Load() || u.p.MediaRole == media.RoleCore {
			break
		}
		md := new(plugnmeet.MediaServerConnInfo)
		if err := protojson.Unmarshal([]byte(u.env.GetMsg()), md); err != nil {
			u.errNote("mediaServerData.decode", err)
			return
		}
		u.mu.Lock()
		u.mediaURL = md.GetUrl()
		u.mediaToken = md.GetToken()
		u.mu.Unlock()

	case plugnmeet.NatsMsgServerToClientEvents_RES_JOINED_USERS_LIST:
		if u.waiting.Load() {
			return
		}
		u.onUsersList(u.env.GetMsg())

	case plugnmeet.NatsMsgServerToClientEvents_PONG:
		// msg = server's lastPing (UnixMilli string) — evidence + RTT.
		lastPing := u.env.GetMsg()
		u.mu.Lock()
		sent := u.lastPingSent
		u.lastPongAt = time.Now()
		u.consecMissed = 0
		u.mu.Unlock()
		if lastPing == "" {
			r.AddError("pong.badLastPing")
			return
		}
		// evidence captured by report (latency bucket "ping")
		if !sent.IsZero() {
			r.Record("ping", time.Since(sent))
		}
		r.PingOK()

	case plugnmeet.NatsMsgServerToClientEvents_RESP_RENEW_PNM_TOKEN:
		// msg = renewed JWT
		if u.env.GetMsg() == "" {
			r.AddError("renew.empty")
			return
		}
		// store token under u.mu: sendRenew reads it from the renewal-timer goroutine
		u.mu.Lock()
		sent := u.renewSent
		u.token = u.env.GetMsg()
		u.mu.Unlock()
		if !sent.IsZero() {
			r.Record("renew", time.Since(sent))
		}

	case plugnmeet.NatsMsgServerToClientEvents_RESP_ONLINE_USERS_LIST:
		if u.waiting.Load() {
			return
		}
		kv := new(onlineIDs)
		if err := json.Unmarshal([]byte(u.env.GetMsg()), kv); err != nil {
			u.errNote("onlineList.decode", err)
			return
		}
		u.mu.Lock()
		sent := u.onlineSent
		u.mu.Unlock()
		if !sent.IsZero() {
			r.Record("onlineList", time.Since(sent))
		}
		_ = len(kv.Ids) // online user count

	default:
		// census covers everything else (USER_JOINED, ROOM_METADATA_UPDATE, ...)
	}
}

// onlineIDs matches the RESP_ONLINE_USERS_LIST msg JSON ({ids, hiddenIds});
// no protocol type exists.
type onlineIDs struct {
	Ids       []string `json:"ids"`
	HiddenIds []string `json:"hiddenIds"`
}

func (u *runner) onUsersList(msg string) {
	env := new(usersChunkEnvelope)
	if err := json.Unmarshal([]byte(msg), env); err != nil {
		u.errNote("usersList.decode", err)
		return
	}
	now := time.Now()
	u.mu.Lock()
	// Chunk pairing with the armed request: only chunks continuing the
	// expected order count; the request's own final chunk records the sample
	// and disarms. Broadcast responses aggregate peers below without a sample.
	var ulSample time.Duration
	ulPaired := false
	if !u.ulSent.IsZero() && env.Chunk == u.ulNext {
		u.ulNext++
		if env.Chunk == env.Total-1 {
			ulSample = now.Sub(u.ulSent)
			ulPaired = true
			u.ulSent = time.Time{}
			u.ulNext = 0
		}
	}
	for _, raw := range env.Users {
		ui := new(plugnmeet.NatsKvUserInfo)
		if err := protojson.Unmarshal(raw, ui); err != nil {
			u.mu.Unlock()
			u.errNote("usersList.user.decode", err)
			return
		}
		// presenter truth: the 60s refresh is the full census.
		if ui.GetUserId() == u.cfg.UserID {
			u.selfPresenter.Store(ui.GetIsPresenter())
		}
		if ui.GetUserId() == u.cfg.UserID || ui.GetUserId() == "" {
			continue
		}
		md, merr := parseUserMetadata(ui.GetMetadata())
		if merr != nil {
			u.mu.Unlock()
			u.errNote("usersList.metadata.decode", merr)
			return
		}
		waiting := md.GetWaitForApproval()
		if u.peerWaiting == nil {
			u.peerWaiting = make(map[string]bool)
		}
		if waiting {
			u.peerWaiting[ui.GetUserId()] = true
		} else {
			delete(u.peerWaiting, ui.GetUserId())
		}
		// users-list re-syncs re-deliver the same ids; the membership set
		// keeps duplicates out (pickPeer keeps working off the slice).
		if _, dup := u.peerSet[ui.GetUserId()]; !dup {
			u.peerSet[ui.GetUserId()] = struct{}{}
			u.peers = append(u.peers, ui.GetUserId())
		}
		// Waiting-room users are not sync donors/targets (mirrors the client).
		if !waiting && (u.donorID == "" || ui.GetJoinedAt() < u.donorAt) {
			u.donorID = ui.GetUserId()
			u.donorAt = ui.GetJoinedAt()
		}
	}
	done := env.Chunk == env.Total-1
	u.mu.Unlock()
	if ulPaired {
		u.p.Rep.Record("usersList", ulSample)
	}
	if done {
		select {
		case u.chUL <- struct{}{}:
		default:
		}
	}
}

// usersChunkEnvelope mirrors pnm-server GetOnlineUsersListAsJsonChunks:
// {"chunk":0,"total":1,"users":[protojson NatsKvUserInfo, ...]}; chunk size
// 50, so at ≤50 users total==1. No protocol type exists.
type usersChunkEnvelope struct {
	Chunk int               `json:"chunk"`
	Total int               `json:"total"`
	Users []json.RawMessage `json:"users"`
}
