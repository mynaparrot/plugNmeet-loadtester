package transport

import (
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/mynaparrot/plugnmeet-protocol/plugnmeet"
	"github.com/nats-io/nats.go"
)

// SessionConfig carries everything verifyToken returned plus the access token.
type SessionConfig struct {
	ServerURL      string
	ApiKey         string
	ApiSecret      string
	AccessToken    string
	NatsWsUrls     []string
	RoomID         string
	UserID         string
	RoomStreamName string
	Subjects       *plugnmeet.NatsSubjects
	// OnReconnect is invoked on every NATS reconnect attempt (optional).
	OnReconnect func()
}

// ConnectNats connects to NATS over WebSocket with client-parity options
// mirroring pnm-client ConnectNats.ts wsconnect (name plugnmeet-client-{roomId}_{userId},
// token auth, no_echo, 10s ping).
func ConnectNats(cfg SessionConfig) (*nats.Conn, error) {
	if len(cfg.NatsWsUrls) == 0 {
		return nil, fmt.Errorf("no nats ws urls")
	}

	// Add the scheme-default port while preserving path/query untouched.
	natsURL := cfg.NatsWsUrls[0]
	if u, err := url.Parse(natsURL); err == nil && u.Port() == "" {
		var port string
		switch u.Scheme {
		case "wss", "tls":
			port = "443"
		case "ws", "nats":
			port = "80"
		}
		if port != "" {
			u.Host = net.JoinHostPort(u.Hostname(), port)
			natsURL = u.String()
		}
	}

	name := fmt.Sprintf("plugnmeet-client-%s_%s", cfg.RoomID, cfg.UserID)
	opts := []nats.Option{
		nats.Token(cfg.AccessToken),
		nats.Name(name),
		nats.NoEcho(),
		nats.PingInterval(10 * time.Second),
		nats.MaxPingsOutstanding(3),
		nats.ReconnectWait(2 * time.Second),
		nats.Timeout(10 * time.Second),
	}
	if cfg.OnReconnect != nil {
		opts = append(opts, nats.ReconnectErrHandler(func(_ *nats.Conn, _ error) {
			cfg.OnReconnect()
		}))
	}
	return nats.Connect(natsURL, opts...)
}

// SubscribeUserRoomEvents subscribes to the fixed per-user push delivery subject,
// mirroring the web client's push consumer subscription.
func SubscribeUserRoomEvents(conn *nats.Conn, cfg SessionConfig, handler nats.MsgHandler) (*nats.Subscription, error) {
	subject := fmt.Sprintf("_INBOX.%s.%s.events", cfg.RoomID, cfg.UserID)
	sub, err := conn.Subscribe(subject, handler)
	if err != nil {
		return nil, err
	}
	if err := conn.Flush(); err != nil {
		_ = sub.Unsubscribe()
		return nil, err
	}
	return sub, nil
}
