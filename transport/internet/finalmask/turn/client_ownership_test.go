package turn

import (
	"net"
	"testing"

	"github.com/pion/stun/v3"
	"github.com/stretchr/testify/require"
)

func TestHandleMessageOwnsQueuedResponses(t *testing.T) {
	for _, class := range []stun.MessageClass{stun.ClassSuccessResponse, stun.ClassErrorResponse} {
		t.Run(class.String(), func(t *testing.T) {
			m := stun.MustBuild(stun.TransactionID, stun.NewType(stun.MethodAllocate, class), dataAttr([]byte("response")))
			responses := make(chan *stun.Message, 1)
			a := &allocation{txs: map[[stun.TransactionIDSize]byte]chan *stun.Message{m.TransactionID: responses}}
			a.handleMessage(m)
			clear(m.Raw)

			select {
			case got := <-responses:
				data, err := got.Get(stun.AttrData)
				require.NoError(t, err)
				require.Equal(t, "response", string(data))
				require.NoError(t, got.Decode())
			default:
				t.Fatal("response was not queued")
			}
		})
	}
}

func TestHandleMessageOwnsQueuedIndicationPayload(t *testing.T) {
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 12345}
	c := &conn{q: make(chan []byte, 1)}
	a := &allocation{peers: map[string]*peer{
		addr.String(): {conns: map[*conn]struct{}{c: {}}},
	}}
	m := stun.MustBuild(stun.TransactionID, stun.NewType(stun.MethodData, stun.ClassIndication),
		peerAttr(addr.IP, addr.Port), dataAttr([]byte("indication")))
	a.handleMessage(m)
	clear(m.Raw)

	select {
	case got := <-c.q:
		require.Equal(t, "indication", string(got))
	default:
		t.Fatal("indication payload was not queued")
	}
}
