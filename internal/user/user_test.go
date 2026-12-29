package user

import (
	"testing"

	"github.com/mynaparrot/plugnmeet-loadtester/internal/report"
	"github.com/mynaparrot/plugnmeet-loadtester/internal/transport"
	"github.com/mynaparrot/plugnmeet-protocol/plugnmeet"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
)

func newCoreMsgTestRunner() *runner {
	return &runner{
		p: Params{Rep: report.New()},
		cfg: transport.SessionConfig{
			RoomID: "room1",
			UserID: "user1",
			Subjects: &plugnmeet.NatsSubjects{
				SystemPublic:  "sysPublic",
				SystemPrivate: "sysPrivate",
			},
		},
		seenKinds: make(map[plugnmeet.NatsMsgServerToClientEvents]struct{}),
	}
}

func TestOnMsgAcceptsCoreMessage(t *testing.T) {
	u := newCoreMsgTestRunner()

	data, err := proto.Marshal(&plugnmeet.NatsMsgServerToClient{
		Event: plugnmeet.NatsMsgServerToClientEvents_ROOM_METADATA_UPDATE,
	})
	if err != nil {
		t.Fatal(err)
	}

	u.onMsg(&nats.Msg{Subject: "sysPublic.room1.system", Data: data})

	if got := u.p.Rep.MsgRx(); got != 1 {
		t.Fatalf("expected one received message, got %d", got)
	}
	if got := u.p.Rep.Errors(); got != 0 {
		t.Fatalf("expected no errors, got %d", got)
	}
}

func TestOnMsgRecordsMalformedEnvelope(t *testing.T) {
	u := newCoreMsgTestRunner()

	u.onMsg(&nats.Msg{Subject: "sysPrivate.room1.user1.system", Data: []byte{0xff, 0xff}})

	if got := u.p.Rep.MsgRx(); got != 0 {
		t.Fatalf("expected malformed message not to count as received, got %d", got)
	}
	if got := u.p.Rep.Errors(); got != 1 {
		t.Fatalf("expected one badEnvelope error, got %d", got)
	}
}
