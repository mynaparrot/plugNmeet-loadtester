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
	// TokenHandler, when set, supplies the latest token on connects/reconnects
	// (mirrors the web client's tokenAuthenticator).
	TokenHandler func() string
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
	tokenOpt := nats.Token(cfg.AccessToken)
	if cfg.TokenHandler != nil {
		tokenOpt = nats.TokenHandler(cfg.TokenHandler)
	}
	opts := []nats.Option{
		tokenOpt,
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

// Subscriber is the minimal connection surface needed to attach the private
// room-event consumer.
type Subscriber interface {
	Subscribe(subject string, handler nats.MsgHandler) (*nats.Subscription, error)
	Flush() error
}

// SubscribeUserRoomEvents subscribes to the fixed per-user push delivery subject,
// mirroring the web client's push consumer subscription.
func SubscribeUserRoomEvents(conn Subscriber, cfg SessionConfig, handler nats.MsgHandler) (*nats.Subscription, error) {
	subject := fmt.Sprintf("_INBOX.%s.%s.events", cfg.RoomID, cfg.UserID)
	sub, err := conn.Subscribe(subject, handler)
	if err != nil {
		return nil, err
	}
	if err := conn.Flush(); err != nil {
		if sub != nil {
			_ = sub.Unsubscribe()
		}
		return nil, err
	}
	return sub, nil
}
