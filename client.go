package deribit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/chuckpreslar/emission"
	"github.com/sourcegraph/jsonrpc2"
	"nhooyr.io/websocket"

	"github.com/coinhako/deribit-api/models"
)

const (
	RealBaseURL = "wss://www.deribit.com/ws/api/v2/"
	TestBaseURL = "wss://test.deribit.com/ws/api/v2/"
)

const (
	MaxTryTimes = 10000
)

var ErrAuthenticationIsRequired = errors.New("authentication is required")

// Event is wrapper of received event
type Event struct {
	Channel string          `json:"channel"`
	Data    json.RawMessage `json:"data"`
}

type Configuration struct {
	Ctx           context.Context
	Addr          string `json:"addr"`
	ApiKey        string `json:"api_key"`
	SecretKey     string `json:"secret_key"`
	AutoReconnect bool   `json:"auto_reconnect"`
	DebugMode     bool   `json:"debug_mode"`
	// DialAttempts caps the dials NewWithContext makes. Zero or less means MaxTryTimes. New and the
	// auto-reconnect ignore it, because neither can hand a failed dial to a caller.
	DialAttempts int `json:"dial_attempts"`
}

type Client struct {
	ctx           context.Context
	addr          string
	apiKey        string
	secretKey     string
	autoReconnect bool
	debugMode     bool

	conn         *websocket.Conn
	rpcConn      *jsonrpc2.Conn
	mu           sync.RWMutex
	heartCancel  chan struct{}
	heartStopped bool
	isConnected  bool
	closed       bool

	auth struct {
		token   string
		refresh string
	}

	subscriptions    []string
	subscriptionsMap map[string]struct{}

	emitter *emission.Emitter
}

func New(cfg *Configuration) *Client {
	client := clientFor(cfg)
	err := client.start()
	if err != nil {
		log.Fatal(err)
	}
	return client
}

// NewWithContext connects like New, but stops retrying once ctx ends and returns ctx's error,
// where New retries for good and exits the process when it runs out of tries. ctx bounds only
// connecting, including the auth and heartbeat setup: calls on the returned client use cfg.Ctx,
// as they do with New.
func NewWithContext(ctx context.Context, cfg *Configuration) (*Client, error) {
	client := clientFor(cfg)
	attempts := cfg.DialAttempts
	if attempts <= 0 {
		attempts = MaxTryTimes
	}
	if err := client.startContext(ctx, attempts); err != nil {
		return nil, err
	}
	return client, nil
}

func clientFor(cfg *Configuration) *Client {
	ctx := cfg.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return &Client{
		ctx:              ctx,
		addr:             cfg.Addr,
		apiKey:           cfg.ApiKey,
		secretKey:        cfg.SecretKey,
		autoReconnect:    cfg.AutoReconnect,
		debugMode:        cfg.DebugMode,
		subscriptionsMap: make(map[string]struct{}),
		emitter:          emission.NewEmitter(),
	}
}

// setIsConnected sets state for isConnected
func (c *Client) setIsConnected(state bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.isConnected = state
}

// IsConnected returns the WebSocket connection state
func (c *Client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.isConnected
}

func (c *Client) Subscribe(channels []string) {
	c.subscriptions = append(c.subscriptions, channels...)
	c.subscribe(channels)
}

func (c *Client) subscribe(channels []string) {
	var publicChannels []string
	var privateChannels []string

	for _, v := range c.subscriptions {
		if _, ok := c.subscriptionsMap[v]; ok {
			continue
		}
		if strings.HasPrefix(v, "user.") {
			privateChannels = append(privateChannels, v)
		} else {
			publicChannels = append(publicChannels, v)
		}
	}

	if len(publicChannels) > 0 {
		c.PublicSubscribe(&models.SubscribeParams{
			Channels: publicChannels,
		})
	}
	if len(privateChannels) > 0 {
		c.PrivateSubscribe(&models.SubscribeParams{
			Channels: privateChannels,
		})
	}

	allChannels := append(publicChannels, privateChannels...)
	for _, v := range allChannels {
		c.subscriptionsMap[v] = struct{}{}
	}
}

func (c *Client) start() error {
	return c.startContext(context.Background(), MaxTryTimes)
}

func (c *Client) startContext(ctx context.Context, attempts int) error {
	c.setIsConnected(false)
	c.subscriptionsMap = make(map[string]struct{})
	c.subscriptions = make([]string, 0)
	c.conn = nil
	c.rpcConn = nil
	c.mu.Lock()
	c.heartCancel = make(chan struct{})
	c.heartStopped = false
	c.mu.Unlock()

	var dialErr error
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		conn, _, err := c.connect()
		if err != nil {
			log.Println(err)
			dialErr = err
			if i == attempts-1 {
				break
			}
			tm := (i + 1) * 5
			log.Printf("Sleep %vs", tm)
			if err := sleepUnlessDone(ctx, time.Duration(tm)*time.Second); err != nil {
				return err
			}
			continue
		}
		c.conn = conn
		break
	}
	if c.conn == nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		return fmt.Errorf("connect fail: %v", dialErr)
	}

	c.rpcConn = jsonrpc2.NewConn(context.Background(), NewObjectStream(c.conn), c)

	c.setIsConnected(true)

	// auth
	if c.apiKey != "" && c.secretKey != "" {
		if err := c.authenticate(ctx, c.apiKey, c.secretKey); err != nil {
			log.Printf("auth error: %v", err)
		}
	}

	// subscribe
	c.subscribe(c.subscriptions)

	c.setHeartbeat(ctx, &models.SetHeartbeatParams{Interval: 30})

	if err := ctx.Err(); err != nil {
		// NOTE: [Duc] Close waits for the peer's close frame. The caller has given up, so it must
		// not wait for that too.
		go c.rpcConn.Close()
		return err
	}

	if c.autoReconnect {
		go c.reconnect()
	}

	go c.heartbeat()

	return nil
}

// Call issues JSONRPC v2 calls
func (c *Client) Call(method string, params interface{}, result interface{}) (err error) {
	return c.call(c.ctx, method, params, result)
}

// CallContext is Call bounded by ctx. Once ctx ends, it returns ctx's error and stops waiting for the reply.
func (c *Client) CallContext(ctx context.Context, method string, params interface{}, result interface{}) (err error) {
	return c.call(ctx, method, params, result)
}

func (c *Client) call(ctx context.Context, method string, params interface{}, result interface{}) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = errors.New(fmt.Sprintf("%v", r))
		}
	}()

	if !c.IsConnected() {
		return errors.New("not connected")
	}
	if params == nil {
		params = emptyParams
	}

	if token, ok := params.(privateParams); ok {
		if c.auth.token == "" {
			return ErrAuthenticationIsRequired
		}
		token.setToken(c.auth.token)
	}

	return c.rpcConn.Call(ctx, method, params, result)
}

// Handle implements jsonrpc2.Handler
func (c *Client) Handle(ctx context.Context, conn *jsonrpc2.Conn, req *jsonrpc2.Request) {
	// log.Printf("Handle %v", req.Method)
	if req.Method == "subscription" {
		// update events
		if req.Params != nil && len(*req.Params) > 0 {
			var event Event
			if err := json.Unmarshal(*req.Params, &event); err != nil {
				// c.setError(err)
				return
			}
			c.subscriptionsProcess(&event)
		}
	}
}

func (c *Client) heartbeat() {
	t := time.NewTicker(3 * time.Second)
	for {
		select {
		case <-t.C:
			c.Test()
		case <-c.heartCancel:
			return
		}
	}
}

func (c *Client) reconnect() {
	notify := c.rpcConn.DisconnectNotify()
	<-notify
	c.setIsConnected(false)

	// A disconnect caused by Close is deliberate: reconnecting would resurrect the very
	// client the caller asked us to release.
	if c.IsClosed() {
		return
	}

	log.Println("disconnect, reconnect...")

	c.stopHeartbeat()

	time.Sleep(1 * time.Second)

	c.start()
}

// stopHeartbeat closes heartCancel at most once for the current connection. Both reconnect and
// Close reach it, and closing an already-closed channel panics.
func (c *Client) stopHeartbeat() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.heartCancel == nil || c.heartStopped {
		return
	}
	close(c.heartCancel)
	c.heartStopped = true
}

// IsClosed reports whether Close has been called.
func (c *Client) IsClosed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.closed
}

// Close releases the connection and stops the heartbeat goroutine that start launched. It is
// safe to call more than once, and safe with AutoReconnect either enabled or disabled — a client
// closed here is not reconnected.
//
// Without this a caller that replaces a Client cannot reclaim it: heartbeat exits only on
// heartCancel, which is otherwise closed solely on the autoReconnect path, so an abandoned
// client keeps calling Test every 3s and keeps decoding everything it is still subscribed to.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.isConnected = false
	rpcConn := c.rpcConn
	c.mu.Unlock()

	c.stopHeartbeat()

	if rpcConn == nil {
		return nil
	}

	// NOTE: [Duc] The close handshake writes the close frame, then reads for the peer's reply.
	// websocket v1.8.5 cannot parse Deribit's permessage-deflate rsv bits, so that read always
	// fails and Close reports an error even though the write landed and the socket is gone.
	// MEASURED against live Deribit: feed silent, goroutines reclaimed, IsConnected false.
	// Surfacing it would make every caller log a failed release that in fact succeeded.
	_ = rpcConn.Close()

	return nil
}

func sleepUnlessDone(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) connect() (*websocket.Conn, *http.Response, error) {
	ctx, _ := context.WithTimeout(context.Background(), 10*time.Second)
	// defer cancel()
	conn, resp, err := websocket.Dial(ctx, c.addr, &websocket.DialOptions{})
	if err == nil {
		conn.SetReadLimit(32768 * 64 * 16)
	}
	return conn, resp, err
}
