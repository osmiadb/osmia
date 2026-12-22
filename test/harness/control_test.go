//go:build osmiatest

package harness

import (
	"bytes"
	"encoding/json/v2"
	"net"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type fakeConn struct {
	net.Conn
	written bytes.Buffer
	replies *bytes.Buffer
}

func (c *fakeConn) Write(p []byte) (int, error) { return c.written.Write(p) }
func (c *fakeConn) Read(p []byte) (int, error)  { return c.replies.Read(p) }
func (c *fakeConn) Close() error                { return nil }

func TestControlSpaceWireFormat(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 123456789, time.UTC).Format(time.RFC3339Nano)
	fc := &fakeConn{replies: bytes.NewBufferString(`{"avail_bytes":0,"used_bytes":64,"now":"` + now + `","space_gen":7}` + "\n")}
	ctrl := newControl(fc)

	resp, err := ctrl.do(controlRequest{
		Op:         "space",
		Name:       testport.DiskSpace,
		Mode:       "avail",
		AvailBytes: new(uint64(0)),
	})
	if err != nil {
		t.Fatal(err)
	}
	var sent map[string]any
	if err := json.Unmarshal(fc.written.Bytes(), &sent); err != nil {
		t.Fatalf("decode sent request: %v", err)
	}
	if sent["op"] != "space" || sent["name"] != "disk_space" || sent["mode"] != "avail" || sent["avail_bytes"] != float64(0) {
		t.Fatalf("sent JSON = %v, want op=space name=disk_space mode=avail avail_bytes=0", sent)
	}
	if resp.AvailBytes == nil || *resp.AvailBytes != 0 || resp.UsedBytes == nil || *resp.UsedBytes != 64 || resp.SpaceGen == nil || *resp.SpaceGen != 7 || resp.Now != now {
		t.Fatalf("decoded response = %+v, want avail=0 used=64 now=%q gen=7", resp, now)
	}
}
