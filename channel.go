package celeris

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ChannelState is where a channel is in its lifecycle.
type ChannelState string

const (
	// StateIdle means created and never connected.
	StateIdle ChannelState = "idle"

	// StateConnecting means the first connection attempt is running.
	StateConnecting ChannelState = "connecting"

	// StateConnected means a WebSocket is established. Nothing more is
	// implied.
	StateConnected ChannelState = "connected"

	// StateReconnecting means the connection dropped and is being recovered.
	StateReconnecting ChannelState = "reconnecting"

	// StateFailed means connecting or recovery failed. Connect may be called
	// again.
	StateFailed ChannelState = "failed"

	// StateClosing means Close is shutting the connection down.
	StateClosing ChannelState = "closing"

	// StateClosed is terminal. Create a new channel to connect again.
	StateClosed ChannelState = "closed"
)

var (
	errAttemptTimedOut = errors.New("connection attempt timed out")
	errChannelClosed   = errors.New("channel closed")
)

// Channel is one WebSocket connection. Every segment of the channel is
// multiplexed over it; another Channel, even for the same reference, is
// another connection (SEG-01). Obtain one with [Client.Channel].
//
// A Channel is safe for concurrent use. Close it when done.
type Channel struct {
	client    *Client
	reference string

	mutex sync.Mutex

	state      ChannelState
	generation uint64
	connection *connection

	retriesUsed int
	retryTimer  *time.Timer
	connectedAt time.Time

	// When the connection dropped, or zero when there is no outage. Its
	// monotonic reading measures the outage.
	disconnectedAt time.Time

	// Cancels the attempt in flight; Close cancels it with errChannelClosed.
	attemptCancel context.CancelCauseFunc

	closeStarted bool
	closed       chan struct{}

	queue         commandQueue
	deduplication deduplicationWindow

	messageInterests  orderedMap[int]
	presenceInterests orderedMap[int]

	// Issues presence query request ids. Kept per channel rather than per
	// socket, so an id is never reused across reconnects (QUERY-01).
	presenceRequestCount uint64
	pendingPresence      *presenceQuery

	messageListeners        map[string]*listenerSet[func([]byte, MessageMetadata)]
	presenceListeners       map[string]*listenerSet[func(PresenceEvent)]
	channelMessageListeners listenerSet[func([]byte, MessageMetadata)]
	stateListeners          listenerSet[func(ChannelState)]
	recoveryListeners       listenerSet[func(RecoveryEvent)]
	noticeListeners         listenerSet[func(ServerNotice)]
	errorListeners          listenerSet[func(error)]

	events   []func() func()
	draining bool
	idle     *sync.Cond
} // end struct Channel

type presenceQuery struct {
	requestID string
	result    chan presenceResult
	timer     *time.Timer
} // end struct presenceQuery

type presenceResult struct {
	page PresencePage
	err  error
} // end struct presenceResult

func newChannel(client *Client, reference string) *Channel {
	channel := &Channel{
		client:            client,
		reference:         reference,
		state:             StateIdle,
		closed:            make(chan struct{}),
		messageListeners:  map[string]*listenerSet[func([]byte, MessageMetadata)]{},
		presenceListeners: map[string]*listenerSet[func(PresenceEvent)]{},
	}

	channel.queue.channel = channel
	channel.idle = sync.NewCond(&channel.mutex)

	return channel
} // end function newChannel

// State returns the current state. It may change as soon as it is read.
func (channel *Channel) State() ChannelState {
	channel.mutex.Lock()
	defer channel.mutex.Unlock()

	return channel.state
} // end method State

// Events returns the handler for channel-wide listeners.
func (channel *Channel) Events() ChannelEventHandler {
	return ChannelEventHandler{channel: channel}
} // end method Events

// Segment returns a handle for the segment with the given id. It does no
// network work, and any number of handles for one segment share its
// subscriptions and listeners. It fails with [ErrConfiguration] for an id that
// is empty, contains CR or LF, or is not valid UTF-8.
func (channel *Channel) Segment(segmentID string) (*Segment, error) {
	if rule := identifierRule(segmentID); rule != "" {
		return nil, configurationError("segment ID", failure("", rule))
	}

	return &Segment{channel: channel, id: segmentID}, nil
} // end method Segment

// DefaultSegment returns a handle for the segment every connection joins
// automatically (SEG-01).
func (channel *Channel) DefaultSegment() *Segment {
	return &Segment{channel: channel, id: defaultSegmentID}
} // end method DefaultSegment

// Connect opens the connection. It returns once the WebSocket is established
// and held subscriptions are queued to be restored ahead of any publish, or
// fails without retrying: only a connection that was up recovers
// automatically.
//
// It fails with [ErrOperationInProgress] while connecting, connected or
// reconnecting, and with [ErrNotConnected] once the channel is closing or
// closed. A failed attempt leaves the channel [StateFailed], from which
// Connect may be called again. Cancelling ctx abandons the attempt.
func (channel *Channel) Connect(ctx context.Context) error {
	channel.mutex.Lock()

	switch channel.state {
	case StateConnecting, StateConnected, StateReconnecting:
		state := channel.state
		channel.mutex.Unlock()

		return newError(ErrOperationInProgress, "Connect was already called; the channel is "+string(state)+".")
	case StateClosing, StateClosed:
		channel.mutex.Unlock()

		return newError(ErrNotConnected, "Channel is closed; create a new one with Client.Channel.")
	}

	channel.generation++
	generation := channel.generation
	channel.retriesUsed = 0
	channel.disconnectedAt = time.Time{}
	channel.deduplication.clear()
	channel.queueStateChange(StateConnecting)
	channel.mutex.Unlock()
	channel.dispatchEvents()

	err := channel.establishConnection(ctx, generation, nil, 0)

	if err != nil {
		channel.mutex.Lock()

		if generation == channel.generation {
			channel.generation++
			channel.queueStateChange(StateFailed)
		}

		channel.mutex.Unlock()
	}

	channel.dispatchEvents()

	return err
} // end method Connect

// Close closes the connection and every segment handle with it. It is
// terminal and idempotent, and returns within about five seconds even when
// the server does not answer the closing handshake. Publishes and presence
// queries still waiting fail with [ErrCancelled].
//
// Listeners may still receive events queued before Close returned, including
// the closing and closed state changes.
func (channel *Channel) Close() {
	channel.mutex.Lock()

	if channel.closeStarted {
		channel.mutex.Unlock()
		<-channel.closed

		return
	}

	channel.closeStarted = true
	channel.rejectPendingPresence(newError(ErrCancelled, "Channel closed while the presence query was pending."))
	channel.generation++
	stopTimer(&channel.retryTimer)

	if channel.attemptCancel != nil {
		channel.attemptCancel(errChannelClosed)
		channel.attemptCancel = nil
	}

	cancelled := errClosedBeforeSent()
	channel.queue.reset(cancelled)

	connection := channel.connection
	channel.connection = nil

	if connection != nil {
		connection.closing = true
		connection.ready.Broadcast()
	}

	channel.queueStateChange(StateClosing)
	channel.mutex.Unlock()

	// Events are delivered only once the channel is closed, so a listener that
	// calls Close again returns at once instead of waiting on this call.
	if connection != nil {
		budget := time.NewTimer(closeBudget)

		select {
		case <-connection.writerDone:
		case <-budget.C:
			channel.mutex.Lock()
			connection.failUnwritten(cancelled)
			connection.abandon()
			channel.mutex.Unlock()
		}

		budget.Stop()
	}

	channel.mutex.Lock()
	channel.queueStateChange(StateClosed)
	close(channel.closed)
	channel.mutex.Unlock()
	channel.dispatchEvents()
} // end method Close

// establishConnection runs one attempt: fresh credentials, the handshake,
// then installing the socket. On success the channel is connected and, for a
// reconnect, the recovery event is queued, all before any received message is
// routed.
func (channel *Channel) establishConnection(parent context.Context, generation uint64, reconnect *CredentialRequest, retryIndex int) error {
	timeout := channel.client.connectTimeout

	if reconnect != nil {
		timeout = channel.client.reconnectTimeout
	}

	// Deriving from the caller's context runs its code, so it happens outside
	// the mutex.
	attemptContext, cancelAttempt := context.WithCancelCause(parent)
	attemptContext, cancelTimeout := context.WithTimeoutCause(attemptContext, timeout, errAttemptTimedOut)

	defer cancelTimeout()
	defer cancelAttempt(nil)

	channel.mutex.Lock()

	if generation != channel.generation {
		channel.mutex.Unlock()

		return newError(ErrCancelled, "Connection attempt cancelled: the channel was closed or a newer attempt started.")
	}

	channel.attemptCancel = cancelAttempt
	channel.mutex.Unlock()

	request := CredentialRequest{ChannelReference: channel.reference}

	if reconnect != nil {
		request = *reconnect
	}

	socket, err := channel.openSocket(attemptContext, request, timeout)

	channel.mutex.Lock()
	defer channel.mutex.Unlock()

	channel.attemptCancel = nil

	if err != nil {
		return err
	}

	if generation != channel.generation {
		go func() { _ = socket.closeNow() }()

		return newError(ErrCancelled, "Connection attempt cancelled: the channel was closed or a newer attempt started.")
	}

	connection := newConnection(channel, socket)
	channel.connection = connection
	channel.connectedAt = time.Now()
	channel.disconnectedAt = time.Time{}

	// Restoration goes through the queue, so it waits for writer room and
	// reaches the server before the publishes that waited for this socket.
	channel.queue.restore()
	channel.queueStateChange(StateConnected)

	if reconnect != nil {
		recovery := RecoveryEvent{RetryIndex: retryIndex, PossibleGaps: true, PossibleDuplicates: true}
		queueEvent(channel, &channel.recoveryListeners, func(listener func(RecoveryEvent)) { listener(recovery) }, true)
	}

	go connection.writeLoop()
	go channel.receive(connection)
	go connection.heartbeat()

	return nil
} // end method establishConnection

// openSocket acquires credentials and performs the handshake. Every failure
// maps to fixed text: a provider's error and the dialer's error, which quotes
// the credential URL, are never passed on.
func (channel *Channel) openSocket(ctx context.Context, request CredentialRequest, timeout time.Duration) (socket, error) {
	type providerResult struct {
		credentials Credentials
		err         error
	}

	// A context already done never reaches the provider.
	if ctx.Err() != nil {
		return nil, attemptError(ctx, timeout)
	}

	results := make(chan providerResult, 1)

	go func() {
		defer func() {
			if recover() != nil {
				results <- providerResult{err: errProviderPanicked}
			}
		}()

		credentials, err := channel.client.credentialProvider(ctx, request)
		results <- providerResult{credentials: credentials, err: err}
	}()

	var result providerResult

	// A provider that ignores ctx still cannot hold the attempt past its
	// deadline, and what it returns afterwards is discarded.
	select {
	case <-ctx.Done():
		return nil, attemptError(ctx, timeout)
	case result = <-results:
	}

	if ctx.Err() != nil {
		return nil, attemptError(ctx, timeout)
	}

	if result.err != nil {
		return nil, newError(ErrTransport, "Credential acquisition failed: the credential provider returned an error or panicked.")
	}

	if err := validateCredentials(result.credentials); err != nil {
		return nil, err
	}

	connectionSocket, err := channel.client.dial(ctx, credentialURL(channel.client.baseURL, channel.client.appID, channel.reference, result.credentials))

	if err != nil {
		if ctx.Err() != nil {
			return nil, attemptError(ctx, timeout)
		}

		return nil, newError(ErrTransport, "WebSocket handshake failed: the server refused the connection or could not be reached. Check the base URL, the app id, the credentials and the channel reference.")
	}

	return connectionSocket, nil
} // end method openSocket

var errProviderPanicked = errors.New("credential provider panicked")

func attemptError(ctx context.Context, timeout time.Duration) error {
	cause := context.Cause(ctx)

	switch {
	case errors.Is(cause, errAttemptTimedOut):
		return newError(ErrTimeout, "Connection attempt timed out after "+timeout.String()+".")
	case errors.Is(cause, errChannelClosed):
		return newError(ErrCancelled, "Connection attempt cancelled: the channel was closed or a newer attempt started.")
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return newError(ErrTimeout, "Connection attempt ran past its context's deadline.")
	default:
		return newError(ErrCancelled, "Connection attempt cancelled by its context.")
	}
} // end function attemptError

// receive routes what arrives on one socket until it fails or is detached.
type deduplicationWindow struct {
	identifiers map[string]struct{}
	order       []string
} // end struct deduplicationWindow

// recordIfNew returns false for an id already in the window. A new one is
// recorded, evicting the oldest once the window holds limit ids.
func (window *deduplicationWindow) recordIfNew(identifier string, limit int) bool {
	if _, seen := window.identifiers[identifier]; seen {
		return false
	}

	if window.identifiers == nil {
		window.identifiers = map[string]struct{}{}
	}

	window.identifiers[identifier] = struct{}{}
	window.order = append(window.order, identifier)

	if len(window.order) > limit {
		delete(window.identifiers, window.order[0])
		window.order = window.order[1:]
	}

	return true
} // end method recordIfNew

func (window *deduplicationWindow) clear() {
	window.identifiers = nil
	window.order = nil
} // end method clear
