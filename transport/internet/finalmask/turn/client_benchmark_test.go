package turn

import (
	"io"
	"net"
	"testing"

	"github.com/pion/stun/v3"
)

// replaySocket drains the previous delivery before replaying the next datagram.
type replaySocket struct {
	net.PacketConn
	b         *testing.B
	packet    []byte
	remaining int
	check     func()
}

func (s *replaySocket) ReadFrom(buf []byte) (int, net.Addr, error) {
	if s.remaining < s.b.N {
		s.check()
	}
	if s.remaining == 0 {
		return 0, nil, io.EOF
	}
	s.remaining--
	return copy(buf, s.packet), nil, nil
}

func (*replaySocket) Close() error { return nil }

func BenchmarkTURNReadLoop(b *testing.B) {
	// ChannelData bypasses STUN decoding once the peer has a channel binding.
	for _, name := range []string{"DataIndication1200", "ChannelData1200"} {
		b.Run(name, func(b *testing.B) {
			addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 12345}
			a := &allocation{done: make(chan struct{}), peers: make(map[string]*peer)}
			c := a.newConn(addr)
			payload := make([]byte, 1200)
			var packet []byte
			if name == "ChannelData1200" {
				a.byChan = map[uint16]*peer{channelMin: c.peer}
				packet = encodeChannel(channelMin, payload)
			} else {
				packet = stun.MustBuild(stun.TransactionID, stun.NewType(stun.MethodData, stun.ClassIndication),
					peerAttr(addr.IP, addr.Port), dataAttr(payload)).Raw
			}
			a.sock = &replaySocket{b: b, packet: packet, remaining: b.N, check: func() {
				select {
				case data := <-c.q:
					if len(data) != len(payload) {
						b.Fatal("wrong payload size")
					}
				default:
					b.Fatal("missing payload")
				}
			}}
			b.ReportAllocs()
			b.ResetTimer()
			a.readLoop()
		})
	}
	b.Run("AllocateResponse", func(b *testing.B) {
		m := stun.MustBuild(stun.TransactionID, stun.NewType(stun.MethodAllocate, stun.ClassSuccessResponse), stun.Fingerprint)
		responses := make(chan *stun.Message, 1)
		a := &allocation{done: make(chan struct{}), txs: map[[stun.TransactionIDSize]byte]chan *stun.Message{m.TransactionID: responses}}
		a.sock = &replaySocket{b: b, packet: m.Raw, remaining: b.N, check: func() {
			select {
			case <-responses:
			default:
				b.Fatal("missing response")
			}
		}}
		b.ReportAllocs()
		b.ResetTimer()
		a.readLoop()
	})
}
