package deribit

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coinhako/deribit-api/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"nhooyr.io/websocket"
	"nhooyr.io/websocket/wsjson"
)

// deribitIgnoring answers every JSON-RPC call except those to the ignored method, as if Deribit lost them.
func deribitIgnoring(ignored string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		for {
			var call struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if err := wsjson.Read(context.Background(), conn, &call); err != nil {
				return
			}
			if call.Method == ignored {
				continue
			}
			reply := map[string]interface{}{"jsonrpc": "2.0", "id": call.ID, "result": map[string]string{"version": "1.2.26"}}
			if err := wsjson.Write(context.Background(), conn, reply); err != nil {
				return
			}
		}
	}))
}

func TestCallContextReturnsTheReply(t *testing.T) {
	srv := fakeDeribit(0, false, make(chan struct{}))
	defer srv.Close()
	client, err := NewWithContext(context.Background(), &Configuration{Addr: wsURL(srv)})
	require.NoError(t, err)
	defer client.Close()

	var reply models.TestResponse
	require.NoError(t, client.CallContext(context.Background(), "public/test", nil, &reply))

	assert.Equal(t, "1.2.26", reply.Version)
}

func TestCallContextStopsWaitingForTheReplyWhenTheContextEnds(t *testing.T) {
	srv := deribitIgnoring("public/get_book_summary_by_currency")
	defer srv.Close()
	client, err := NewWithContext(context.Background(), &Configuration{Addr: wsURL(srv)})
	require.NoError(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	returned := make(chan error, 1)
	go func() {
		var summaries []models.BookSummary
		params := &models.GetBookSummaryByCurrencyParams{Currency: "BTC"}
		returned <- client.CallContext(ctx, "public/get_book_summary_by_currency", params, &summaries)
	}()

	select {
	case err := <-returned:
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "got %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("CallContext still waited for the lost reply 3 s after its context ended")
	}
	_, err = client.Test()
	assert.NoError(t, err, "giving up on one reply must leave the connection usable for other calls")
}
