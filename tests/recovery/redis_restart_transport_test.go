//go:build recovery

package recovery

import (
	"io"
	"net"
	"testing"
	"time"
)

func TestRedisRestartWindowRequiresCompleteSubmitOnSocket(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	release := make(chan struct{})
	defer close(release)
	hits := make(chan restartWindowHit, 1)
	conn := &restartWindowConn{Conn: client, observe: func(hit restartWindowHit) {
		hits <- hit
		<-release
	}}
	wire := []byte("*12\r\n$7\r\nevalsha\r\n$3\r\nsha\r\n$1\r\n2\r\n$17\r\ntaskq:meta:target\r\n$19\r\ntaskq:email:pending\r\n$6\r\ntarget\r\n$5\r\ndrill\r\n$2\r\n{}\r\n$2\r\n10\r\n$5\r\n60000\r\n$5\r\n15000\r\n$5\r\nemail\r\n")
	first := make(chan error, 1)
	wrote := make(chan error, 1)
	go func() {
		_, err := conn.Write(wire[:len(wire)-2])
		first <- err
		_, err = conn.Write(wire[len(wire)-2:])
		wrote <- err
	}()
	_ = server.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(server, make([]byte, len(wire)-2)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-first:
		if err != nil {
			t.Fatal(err)
		}
	case hit := <-hits:
		t.Fatalf("partial write triggered window: %+v", hit)
	case <-time.After(time.Second):
		t.Fatal("partial command did not return")
	}
	if _, err := io.ReadFull(server, make([]byte, 2)); err != nil {
		t.Fatal(err)
	}
	select {
	case hit := <-hits:
		if hit.TaskID != "target" || hit.conn != conn || hit.Bytes != len(wire) {
			t.Fatalf("wrong write evidence: %+v", hit)
		}
	case err := <-wrote:
		t.Fatalf("write returned before the in-flight request was released: %v", err)
	case <-time.After(time.Second):
		t.Fatal("actual complete socket write was not observed")
	}
}
