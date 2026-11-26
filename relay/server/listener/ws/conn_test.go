package ws_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/netbirdio/netbird/relay/server/listener/ws"
)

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

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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

func newConnPair(tb testing.TB) (server *ws.Conn, client *websocket.Conn) {
	tb.Helper()

	accepted := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			tb.Errorf("accept websocket: %v", err)
			return
		}
		accepted <- c
	}))
	tb.Cleanup(srv.Close)

	client, _, err := websocket.Dial(tb.Context(), srv.URL, nil) //nolint:bodyclose // [websocket.Dial] documents not to close resp.Body yourself.
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = client.CloseNow() })

	server = ws.NewConn(<-accepted, &net.TCPAddr{})
	tb.Cleanup(func() { _ = server.Close() })

	return server, client
}
