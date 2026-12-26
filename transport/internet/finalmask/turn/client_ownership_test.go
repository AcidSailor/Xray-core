package turn

import (
	"io"
	"net"
	"testing"

	"github.com/pion/stun/v3"
	"github.com/stretchr/testify/require"
)

type scriptedSocket struct {
	net.PacketConn
	packets [][]byte
}

func (s *scriptedSocket) ReadFrom(buf []byte) (int, net.Addr, error) {
	clear(buf)
	if len(s.packets) == 0 {
		return 0, nil, io.EOF
	}
	pkt := s.packets[0]
	s.packets = s.packets[1:]
	return copy(buf, pkt), nil, nil
}

func (*scriptedSocket) Close() error { return nil }

func TestReadLoopOwnsQueuedResponses(t *testing.T) {
	for _, class := range []stun.MessageClass{stun.ClassSuccessResponse, stun.ClassErrorResponse} {
		t.Run(class.String(), func(t *testing.T) {
			m := stun.MustBuild(stun.TransactionID, stun.NewType(stun.MethodAllocate, class), dataAttr([]byte("response")))
			responses := make(chan *stun.Message, 1)
			// A truncated response with the right transaction ID must not take the queue slot.
			a := &allocation{
				done: make(chan struct{}),
				sock: &scriptedSocket{packets: [][]byte{m.Raw[:len(m.Raw)-1], m.Raw}},
				txs:  map[[stun.TransactionIDSize]byte]chan *stun.Message{m.TransactionID: responses},
			}
			a.readLoop()
			require.Len(t, responses, 1)
			got := <-responses
			require.Equal(t, m.Raw, got.Raw)
			data, err := got.Get(stun.AttrData)
			require.NoError(t, err)
			require.Equal(t, "response", string(data))
		})
	}
}

func TestReadLoopOwnsQueuedIndicationPayloads(t *testing.T) {
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 12345}
	sock := new(scriptedSocket)
	a := &allocation{done: make(chan struct{}), sock: sock, peers: make(map[string]*peer)}
	c := a.newConn(addr)
	for _, payload := range []string{"first", "other"} {
		m := stun.MustBuild(stun.TransactionID, stun.NewType(stun.MethodData, stun.ClassIndication),
			peerAttr(addr.IP, addr.Port), dataAttr([]byte(payload)))
		sock.packets = append(sock.packets, m.Raw)
	}
	a.readLoop()
	require.Len(t, c.q, 2)
	require.Equal(t, "first", string(<-c.q))
	require.Equal(t, "other", string(<-c.q))
}
