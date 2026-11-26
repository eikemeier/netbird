package ws

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/netbirdio/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const connTestTimeout = 5 * time.Second

func TestConn_WriteBatchDeliversSeparateMessagesInOrder(t *testing.T) {
	server, client := newConnPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), connTestTimeout)
	t.Cleanup(cancel)

	// The second payload is larger than the 4 KiB server write buffer, so the batch
	// spans more than one flush.
	payloads := [][]byte{
		[]byte("first"),
		bytes.Repeat([]byte{0xAB}, 6000),
		[]byte("last"),
	}
	want := 0
	for _, payload := range payloads {
		want += len(payload)
	}

	n, err := server.WriteBatch(ctx, payloads)
	require.NoError(t, err)
	assert.Equal(t, want, n, "the byte count must cover every payload")

	for i, payload := range payloads {
		msgType, got, err := client.Read(ctx)
		require.NoError(t, err)
		assert.Equal(t, websocket.MessageBinary, msgType, "message %d must be a binary message", i)
		assert.Equal(t, payload, got, "message %d must arrive unchanged and in order", i)
	}
}

func TestConn_WriteBatchOnClosedConnection(t *testing.T) {
	server, _ := newConnPair(t)
	require.NoError(t, server.Close())

	n, err := server.WriteBatch(context.Background(), [][]byte{[]byte("payload")})
	assert.ErrorIs(t, err, net.ErrClosed, "the relay's send loop stops on this error")
	assert.Zero(t, n, "a failed batch must not report written bytes")
}

func TestConn_ReadAfterPeerClose(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		status  websocket.StatusCode
		wantErr error
	}{
		{
			name:    "normal closure",
			status:  websocket.StatusNormalClosure,
			wantErr: net.ErrClosed,
		},
		{
			name:    "going away",
			status:  websocket.StatusGoingAway,
			wantErr: websocket.CloseError{Code: websocket.StatusGoingAway},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server, client := newConnPair(t)

			ctx, cancel := context.WithTimeout(t.Context(), connTestTimeout)
			defer cancel()

			// Close waits for the server's close reply, which Read sends when it
			// processes the close frame, so run Close concurrently with Read.
			closeCh := make(chan error, 1)
			go func() { closeCh <- client.Close(tt.status, "") }()

			_, gotErr := server.Read(ctx, make([]byte, 64))
			assert.ErrorIs(t, gotErr, tt.wantErr)

			select {
			case closeErr := <-closeCh:
				require.NoError(t, closeErr)
			case <-ctx.Done():
				t.Errorf("timed out waiting for close handshake: %v", context.Cause(ctx))
			}
		})
	}
}

func TestConn_ReadAfterPeerDrop(t *testing.T) {
	t.Parallel()

	server, client := newConnPair(t)
	require.NoError(t, client.CloseNow())

	ctx, cancel := context.WithTimeout(t.Context(), connTestTimeout)
	defer cancel()

	_, err := server.Read(ctx, make([]byte, 64))
	require.Error(t, err)
	assert.NotErrorIs(t, err, net.ErrClosed)
}

func TestConn_ReadAfterLocalClose(t *testing.T) {
	t.Parallel()

	server, _ := newConnPair(t)
	require.NoError(t, server.Close())

	_, err := server.Read(t.Context(), make([]byte, 64))
	assert.ErrorIs(t, err, net.ErrClosed)
}

func newConnPair(t *testing.T) (*Conn, *websocket.Conn) {
	t.Helper()
	accepted := make(chan *websocket.Conn, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wsConn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		accepted <- wsConn
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	ctx, cancel := context.WithTimeout(context.Background(), connTestTimeout)
	t.Cleanup(cancel)
	client, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.CloseNow() })

	var wsConn *websocket.Conn
	select {
	case wsConn = <-accepted:
	case <-ctx.Done():
		require.FailNow(t, "the server must accept the connection")
	}

	server := NewConn(wsConn, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1})
	t.Cleanup(func() { _ = server.Close() })
	return server, client
}
