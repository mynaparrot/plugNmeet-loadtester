package report

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestWaitingAccountingAndSnapshot(t *testing.T) {
	c := New()
	c.AddWaiting("room1", "u1")
	c.AddWaiting("room1", "u1") // idempotent per user
	c.AddWaiting("room1", "u2")
	c.AddWaiting("room2", "u3")

	if got := c.Waiting(); got != 3 {
		t.Fatalf("Waiting() = %d, want 3", got)
	}
	if c.Joined() != 0 || c.RoomLive("room1") != 0 {
		t.Fatalf("waiting users must not count as joined/live: joined=%d live=%d", c.Joined(), c.RoomLive("room1"))
	}
	s := c.Snapshot()
	if s.Waiting != 3 {
		t.Fatalf("snapshot waiting = %d, want 3", s.Waiting)
	}
	if s.RoomsWaiting["room1"] != 2 || s.RoomsWaiting["room2"] != 1 {
		t.Fatalf("snapshot rooms_waiting = %v, want room1=2 room2=1", s.RoomsWaiting)
	}
	assertWaitingJSON(t, s, 3, map[string]float64{"room1": 2, "room2": 1})
	c.AddJoined("room1", "live1")
	c.AddJoined("room2", "live2")
	s = c.Snapshot()
	if text := textBlock(s); !strings.Contains(text, "joined waiting=3") ||
		!strings.Contains(text, "room1 live=1 joins=1 waiting=2") ||
		!strings.Contains(text, "room2 live=1 joins=1 waiting=1") {
		t.Fatalf("summary text missing waiting gauges:\n%s", text)
	}

	c.RemoveWaiting("missing")
	c.RemoveWaiting("u1")
	c.RemoveWaiting("u1") // idempotent
	if got := c.Waiting(); got != 2 {
		t.Fatalf("Waiting() after removing u1 = %d, want 2", got)
	}
	c.RemoveWaiting("u2")
	s = c.Snapshot()
	if s.RoomsWaiting["room1"] != 0 {
		t.Fatalf("empty room waiting entry was not cleared: %v", s.RoomsWaiting)
	}
	if s.RoomsWaiting["room2"] != 1 {
		t.Fatalf("snapshot rooms_waiting[room2] = %d, want 1", s.RoomsWaiting["room2"])
	}
	c.RemoveWaiting("u3")
	if got := c.Waiting(); got != 0 {
		t.Fatalf("Waiting() after removing all = %d, want 0", got)
	}
	s = c.Snapshot()
	if s.Waiting != 0 || len(s.RoomsWaiting) != 0 {
		t.Fatalf("snapshot waiting not cleared: waiting=%d rooms=%v", s.Waiting, s.RoomsWaiting)
	}
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	if _, ok := raw["waiting"]; ok {
		t.Fatalf("zero waiting should be omitted from JSON: %s", b)
	}
	if _, ok := raw["rooms_waiting"]; ok {
		t.Fatalf("zero rooms_waiting should be omitted from JSON: %s", b)
	}
	if text := textBlock(s); strings.Contains(text, "waiting=") {
		t.Fatalf("zero waiting should be omitted from summary text:\n%s", text)
	}
}

func assertWaitingJSON(t *testing.T, s Snapshot, waiting int, rooms map[string]float64) {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	if got, ok := raw["waiting"].(float64); !ok || int(got) != waiting {
		t.Fatalf("JSON waiting = %v, want %d", raw["waiting"], waiting)
	}
	rw, ok := raw["rooms_waiting"].(map[string]any)
	if !ok {
		t.Fatalf("JSON rooms_waiting missing: %s", b)
	}
	for room, want := range rooms {
		if got, ok := rw[room].(float64); !ok || int(got) != int(want) {
			t.Fatalf("JSON rooms_waiting[%s] = %v, want %v", room, rw[room], want)
		}
	}
}

func TestChurnLeaveNeverActiveUserKeepsLive(t *testing.T) {
	c := New()
	c.AddJoined("room1", "live-user")
	if !c.IsLive("live-user") {
		t.Fatal("joined user should be live")
	}

	c.ChurnLeave("room1", "waiting-user")
	if got := c.RoomLive("room1"); got != 1 {
		t.Fatalf("churn of never-active user decremented live: got %d, want 1", got)
	}
	if c.IsLive("waiting-user") {
		t.Fatal("never-active user must not be live")
	}
	if leaves, _, _, _, _ := c.ChurnStats(); leaves != 1 {
		t.Fatalf("churn leaves = %d, want 1", leaves)
	}

	c.RemoveLive("live-user")
	if c.RoomLive("room1") != 0 || c.IsLive("live-user") {
		t.Fatalf("RemoveLive did not drop live user: live=%d", c.RoomLive("room1"))
	}
	c.RemoveLive("live-user")
	if c.RoomLive("room1") != 0 {
		t.Fatalf("RemoveLive must be idempotent: live=%d", c.RoomLive("room1"))
	}

	c.AddJoined("room1", "churn-user")
	c.ChurnLeave("room1", "churn-user")
	c.ChurnLeave("room1", "churn-user")
	if c.RoomLive("room1") != 0 {
		t.Fatalf("repeated churn leave went negative or over-decremented: live=%d", c.RoomLive("room1"))
	}
	if c.RoomJoined("room1") != 2 {
		t.Fatalf("joined count = %d, want 2", c.RoomJoined("room1"))
	}
}
