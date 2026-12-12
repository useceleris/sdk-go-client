package celeris

import (
	"context"
	"errors"
	"strconv"
	"time"
)

func (channel *Channel) receiveSocketFailure(connection *connection) bool {
	if channel.connection != connection {
		return false
	}

	channel.enterReconnecting(time.Now())

	return true
} // end method receiveSocketFailure

// heartbeatFailure starts recovery when the heartbeat found the channel's own
// socket dead, and reports whether that queued events. The outage began when
// the server was last heard from, so the replay lookback covers what was
// published during the silence. The caller holds the mutex.
func (channel *Channel) heartbeatFailure(connection *connection) bool {
	if channel.connection != connection {
		return false
	}

	channel.enterReconnecting(connection.lastHeard)

	return true
} // end method heartbeatFailure

// enterReconnecting starts recovery from an outage that began at outageStart.
func (channel *Channel) enterReconnecting(outageStart time.Time) {
	channel.rejectPendingPresence(newError(ErrTransport, "Connection lost during the presence query; query again once the channel reconnects."))
	channel.queue.dropConnection()

	now := time.Now()

	if now.Sub(channel.connectedAt) >= retryBudgetReset {
		channel.retriesUsed = 0
	}

	// The monotonic reading is the outage's start; the wall clock moves back
	// by the same span.
	channel.disconnectedAt = now.Add(-now.Sub(outageStart))
	channel.queue.putBack(channel.connection.takeUnwritten())
	channel.connection.abandon()
	channel.connection = nil
	channel.queueStateChange(StateReconnecting)
	channel.scheduleRetry()
} // end method enterReconnecting

func (channel *Channel) scheduleRetry() {
	generation := channel.generation
	delay := retryDelay(channel.retriesUsed, channel.client.random)

	var timer *time.Timer

	timer = time.AfterFunc(delay, func() {
		channel.mutex.Lock()

		if channel.retryTimer != timer || generation != channel.generation {
			channel.mutex.Unlock()

			return
		}

		channel.retryTimer = nil
		channel.mutex.Unlock()
		channel.runReconnectAttempt(generation)
	})

	channel.retryTimer = timer
} // end method scheduleRetry

func (channel *Channel) runReconnectAttempt(generation uint64) {
	channel.mutex.Lock()

	if generation != channel.generation || channel.disconnectedAt.IsZero() {
		channel.mutex.Unlock()

		return
	}

	retryIndex := channel.retriesUsed
	request := CredentialRequest{
		ChannelReference: channel.reference,
		Reconnect:        true,
		DisconnectedAt:   channel.disconnectedAt.Round(0),
		ReplayLookback:   replayLookback(time.Since(channel.disconnectedAt)),
	}

	channel.mutex.Unlock()

	err := channel.establishConnection(context.Background(), generation, &request, retryIndex)

	if err != nil {
		channel.mutex.Lock()

		if generation == channel.generation {
			if errors.Is(err, ErrTransport) || errors.Is(err, ErrTimeout) {
				channel.retriesUsed++

				if channel.retriesUsed >= channel.client.maximumReconnectAttempts {
					channel.failTerminal(err)
				} else {
					channel.scheduleRetry()
				}
			} else {
				channel.failTerminal(err)
			}
		}

		channel.mutex.Unlock()
	}

	channel.dispatchEvents()
} // end method runReconnectAttempt

func (channel *Channel) failTerminal(err error) {
	channel.rejectPendingPresence(newError(ErrTransport, "Connection lost during the presence query; query again once the channel reconnects."))
	channel.queue.reset(err)
	channel.generation++
	stopTimer(&channel.retryTimer)
	channel.queueError(err)
	channel.queueStateChange(StateFailed)
} // end method failTerminal

// addInterest counts one interest; the first registration and the last
// cancellation queue a sync of the segment's subscription.
func (channel *Channel) addInterest(kind interestKind, segmentID string) (*Subscription, error) {
	channel.mutex.Lock()
	defer channel.mutex.Unlock()

	if channel.state == StateClosing || channel.state == StateClosed {
		return nil, newError(ErrNotConnected, "Channel is closed; create a new one with Client.Channel.")
	}

	interests := channel.interests(kind)
	count, _ := interests.get(segmentID)
	interests.set(segmentID, count+1)

	if count == 0 {
		channel.queueInterestSync(kind, segmentID)
	}

	return &Subscription{channel: channel, kind: kind, segmentID: segmentID}, nil
} // end method addInterest

func (channel *Channel) releaseInterest(kind interestKind, segmentID string) {
	interests := channel.interests(kind)
	count, _ := interests.get(segmentID)

	if count > 1 {
		interests.set(segmentID, count-1)

		return
	}

	interests.remove(segmentID)
	channel.queueInterestSync(kind, segmentID)
} // end method releaseInterest

func (channel *Channel) interests(kind interestKind) *orderedMap[int] {
	if kind == messageInterest {
		return &channel.messageInterests
	}

	return &channel.presenceInterests
} // end method interests

// queueInterestSync does nothing without a socket: installing one syncs
// every held interest.
func (channel *Channel) queueInterestSync(kind interestKind, segmentID string) {
	if channel.connection != nil {
		channel.queue.queueInterest(kind, segmentID)
	}
} // end method queueInterestSync

// interestCommand names the command that brings the server in line with the
// segment's interest as it stands now, or "" when none is needed.
// Subscriptions are synced as state, so a resend is always safe.
func (channel *Channel) interestCommand(kind interestKind, segmentID string) string {
	// Presence applies to every segment, the default one included: the
	// server's connect-time auto-join grants message membership only.
	if kind == presenceInterest {
		if _, held := channel.presenceInterests.get(segmentID); held {
			return presenceSubscribeCommand
		}

		return presenceUnsubscribeCommand
	}

	// The server joins the default segment on connect and never leaves it.
	if segmentID == defaultSegmentID {
		return ""
	}

	// Watching presence is not membership, so it never holds the segment.
	if _, held := channel.messageInterests.get(segmentID); held {
		return subscribeCommand
	}

	return unsubscribeCommand
} // end method interestCommand

func (channel *Channel) publish(ctx context.Context, segmentID string, payload []byte, messageID string) error {
	// The context is the caller's code, and encoding copies up to 2 MiB: both
	// happen outside the mutex. Their failures are still reported in the
	// reference's order, after the connection check.
	contextDone := ctx.Err() != nil

	var data []byte
	var encodeErr error

	if messageID != "" {
		data, encodeErr = encodePublish(segmentID, messageID, payload)
	}

	channel.mutex.Lock()

	// While reconnecting the publish waits in the queue for the next socket
	// (QUEUE-01).
	queueable := channel.state == StateConnected && channel.connection != nil || channel.state == StateReconnecting

	if !queueable {
		state := channel.state
		channel.mutex.Unlock()

		return newError(ErrNotConnected, "Channel is not connected; it is "+string(state)+".")
	}

	if contextDone {
		channel.mutex.Unlock()

		return contextError(ctx, "Publish cancelled: its context was already done.", "Publish not sent: its context's deadline had already passed.")
	}

	// An empty id would encode as null; every publish carries one (RESEND-01).
	if messageID == "" {
		channel.mutex.Unlock()

		return configurationError("command", failure("MessageID", "Must not be empty"))
	}

	if encodeErr != nil {
		channel.mutex.Unlock()

		return encodeErr
	}

	publish, err := channel.queue.publish(segmentID, messageID, data)
	channel.mutex.Unlock()

	if err != nil {
		return err
	}

	select {
	case err := <-publish.result:
		return err
	case <-ctx.Done():
	}

	cancelled := contextError(ctx, "Publish cancelled by its context before it was sent.", "Publish ran past its context's deadline before it was sent.")

	channel.mutex.Lock()
	channel.cancelPublish(publish, cancelled)
	channel.mutex.Unlock()

	return <-publish.result
} // end method publish

// cancelPublish settles a publish whose context ended. A rate limit can
// requeue a publish still in the writer, so it may have a copy queued and
// copies in the writer at once: every copy not yet written is taken back, and
// the publish is cancelled unless the socket is writing one, which makes it
// DeliveryUnknown. Either way no later rate limit resends it. The caller
// holds the mutex.
func (channel *Channel) cancelPublish(publish *queuedPublish, cancelled error) {
	if publish.settled {
		return
	}

	connection := publish.connection
	withdrawn := channel.queue.withdraw(publish)
	removed := connection != nil && connection.remove(publish)
	writing := connection != nil && connection.isWriting(publish)

	switch {
	case writing:
		publish.settle(newError(ErrDeliveryUnknown, "Publish's context ended while the socket was writing it, so it may or may not have been sent."))
	case withdrawn || removed:
		publish.settle(cancelled)
	default:
		return
	}

	channel.queue.forget(publish)

	// The room taken back from the writer may let a waiting command through.
	if removed && connection == channel.connection {
		channel.queue.drain()
	}
} // end method cancelPublish

func (channel *Channel) queryPresence(ctx context.Context, segmentID string, page, perPage int32) (PresencePage, error) {
	contextDone := ctx.Err() != nil

	channel.mutex.Lock()

	connection := channel.connection

	if channel.state != StateConnected || connection == nil {
		state := channel.state
		channel.mutex.Unlock()

		return PresencePage{}, newError(ErrNotConnected, "Channel is not connected; it is "+string(state)+".")
	}

	if channel.pendingPresence != nil {
		channel.mutex.Unlock()

		return PresencePage{}, newError(ErrOperationInProgress, "A presence query is already in flight; wait for it to settle before starting another.")
	}

	if contextDone {
		channel.mutex.Unlock()

		return PresencePage{}, contextError(ctx, "Presence query cancelled: its context was already done.", "Presence query not sent: its context's deadline had already passed.")
	}

	channel.presenceRequestCount++
	requestID := strconv.FormatUint(channel.presenceRequestCount, 10)
	data, err := encodePresenceList(segmentID, page, perPage, requestID)

	if err == nil {
		// A query the writer refuses fails without taking the query slot.
		err = channel.queue.sendNow(connection, data)
	}

	if err != nil {
		channel.mutex.Unlock()

		return PresencePage{}, err
	}

	// A timed-out or cancelled query frees its slot and leaves the connection
	// alone: a late reply carries the old request id and is dropped.
	pending := &presenceQuery{requestID: requestID, result: make(chan presenceResult, 1)}
	pending.timer = time.AfterFunc(channel.client.presenceQueryTimeout, func() {
		channel.mutex.Lock()
		defer channel.mutex.Unlock()

		if channel.pendingPresence == pending {
			channel.rejectPendingPresence(newError(ErrTimeout, "Presence query timed out after "+channel.client.presenceQueryTimeout.String()+"."))
		}
	})

	channel.pendingPresence = pending
	channel.mutex.Unlock()

	select {
	case result := <-pending.result:
		return result.page, result.err
	case <-ctx.Done():
	}

	cancelled := contextError(ctx, "Presence query cancelled by its context.", "Presence query ran past its context's deadline.")

	channel.mutex.Lock()

	if channel.pendingPresence == pending {
		channel.rejectPendingPresence(cancelled)
	}

	channel.mutex.Unlock()

	result := <-pending.result

	return result.page, result.err
} // end method queryPresence

// contextError reports an operation whose context ended before it completed:
// a deadline as a timeout, anything else as a cancellation.
func contextError(ctx context.Context, cancelled, timedOut string) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return newError(ErrTimeout, timedOut)
	}

	return newError(ErrCancelled, cancelled)
} // end function contextError

// deduplicationWindow remembers the most recently delivered message ids,
// DeduplicationWindowSize of them. It survives reconnects, absorbing replay
// duplicates, and clears on Connect (REV-01).
