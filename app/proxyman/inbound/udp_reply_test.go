package inbound

import (
	"context"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/udp"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type replySocket struct {
	net.PacketConn
	target net.Addr
}

func (s *replySocket) WriteTo(p []byte, addr net.Addr) (int, error) {
	s.target = addr
	return len(p), nil
}

type replyProxy struct {
	proxy.Inbound
	ready chan stat.Connection
}

func (p *replyProxy) Process(ctx context.Context, _ net.Network, c stat.Connection, _ routing.Dispatcher) error {
	p.ready <- c
	<-ctx.Done()
	return nil
}

func replySession(t testing.TB, src net.Destination) (stat.Connection, *replySocket) {
	t.Helper()
	p := &replyProxy{ready: make(chan stat.Connection, 1)}
	sock := new(replySocket)
	local := net.UDPDestination(net.AnyIP, 12345)
	l := &udpListener{
		ctx: t.Context(), conn: sock, local: local,
		worker:     &inboundWorker{gateway: local, handler: &AlwaysOnInboundHandler{Proxy: p}},
		activeConn: make(map[net.Destination]*udpSessionConn),
	}
	l.handlePacket(&udp.Packet{Source: src, Payload: buf.New()})
	select {
	case c := <-p.ready:
		t.Cleanup(func() { _ = c.Close() })
		return c, sock
	case <-time.After(5 * time.Second):
		t.Fatal("UDP session did not start")
		return nil, nil
	}
}

func TestUDPReplyIgnoresRemoteAddrMutation(t *testing.T) {
	for _, ip := range []string{"192.0.2.1", "2001:db8::1"} {
		t.Run(ip, func(t *testing.T) {
			src := net.UDPDestination(net.ParseAddress(ip), 8000)
			c, sock := replySession(t, src)
			remote := c.RemoteAddr().(*net.UDPAddr)
			remote.Port++
			remote.IP[0] ^= 1
			if _, err := c.Write([]byte("reply")); err != nil {
				t.Fatal(err)
			}
			if got := net.DestinationFromAddr(sock.target); got != src {
				t.Fatalf("reply sent to %v, want %v", got, src)
			}
		})
	}
}

func BenchmarkUDPReply(b *testing.B) {
	c, _ := replySession(b, net.UDPDestination(net.LocalHostIP, 8000))
	data := make([]byte, 1200)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.Write(data); err != nil {
			b.Fatal(err)
		}
	}
}
