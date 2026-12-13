package celeris

func (channel *Channel) receive(connection *connection) {
	finished := false

	// A listener that ends this goroutine, as t.FailNow does, leaves nothing
	// reading the socket, so the socket is replaced. A panic is raised again
	// first: one inside routing may hold the mutex, and taking it here would
	// hang the channel instead of crashing.
	defer func() {
		if failure := recover(); failure != nil {
			panic(failure)
		}

		if !finished {
			channel.mutex.Lock()
			queued := channel.receiveSocketFailure(connection)
			channel.mutex.Unlock()

			if queued {
				go channel.dispatchEvents()
			}
		}
	}()

	for {
		channel.mutex.Lock()
		connection.startReading()
		channel.mutex.Unlock()

		binary, data, err := connection.socket.read(connection.context)

		channel.mutex.Lock()
		connection.stopReading(err == nil)

		if err != nil {
			queued := channel.receiveSocketFailure(connection)
			channel.mutex.Unlock()
			finished = true

			// A socket closed by Close queues nothing here; its events are
			// Close's to deliver.
			if queued {
				channel.dispatchEvents()
			}

			return
		}

		channel.mutex.Unlock()

		// A message that cannot be decoded costs exactly that message:
		// decoding never spans messages, so the next one is unaffected and the
		// connection stays up (DECODE-01).
		var message serverMessage

		if !binary {
			err = protocolError("Expected a binary WebSocket message.", "Message", 0)
		} else {
			message, err = decodeServerMessage(data)
		}

		if err != nil {
			message = decodeFailure{err: err}
		}

		if !channel.route(connection, message) {
			finished = true

			return
		}
	}
} // end method receive

// decodeFailure carries a decoding failure through routing, so it is reported
// in order with everything else.
type decodeFailure struct {
	err error
} // end struct decodeFailure

func (decodeFailure) isServerMessage() {} // end method isServerMessage

// route delivers one decoded message, entry by entry for a batch, waiting
// before each until no listener is running. It reports false once the
// connection is no longer the channel's.
func (channel *Channel) route(connection *connection, message serverMessage) bool {
	switch message := message.(type) {
	case arrayMessage:
		for _, entry := range message.messages {
			if !channel.route(connection, entry) {
				return false
			}
		}

		return true
	case ignoredMessage:
		return true
	}

	channel.mutex.Lock()
	channel.awaitQuiescence()

	if channel.connection != connection {
		channel.mutex.Unlock()

		return false
	}

	channel.routeEntry(message)
	channel.mutex.Unlock()
	channel.dispatchEvents()

	return true
} // end method route

func (channel *Channel) routeEntry(message serverMessage) {
	switch message := message.(type) {
	case deliveryMessage:
		channel.deliver(message)
	case noticeMessage:
		notice := ServerNotice{Timestamp: message.timestamp, Payload: message.payload}
		queueEvent(channel, &channel.noticeListeners, func(listener func(ServerNotice)) { listener(notice) }, true)
	case presenceNotifyMessage:
		channel.deliverPresence(message)
	case presenceListMessage:
		channel.receivePresenceResponse(message)
	case errorMessage:
		channel.receiveServerError(message)
	case decodeFailure:
		channel.queueError(message.err)
	}
} // end method routeEntry

func (channel *Channel) deliver(message deliveryMessage) {
	// Every delivery carries an id, the publisher's or one the server assigns
	// (REV-01). One without leaves the message undeliverable, since it cannot
	// be deduplicated, so it is dropped and reported without taking the
	// connection down (DECODE-01).
	if message.messageID == "" {
		channel.queueError(protocolError("Server message is missing its identifier.", "MessageID", 0))

		return
	}

	// Ids are recorded before fanout, even with no listeners.
	if !channel.deduplication.recordIfNew(message.messageID, channel.client.deduplicationWindowSize) {
		return
	}

	metadata := MessageMetadata{
		TokenReference: message.tokenReference,
		SegmentID:      message.segmentID,
		MessageID:      message.messageID,
		Timestamp:      message.timestamp,
	}

	invoke := func(listener func([]byte, MessageMetadata)) { listener(message.payload, metadata) }

	// The segment's listeners first, then the channel's (MSG-02).
	if listeners := channel.messageListeners[message.segmentID]; listeners != nil {
		queueEvent(channel, listeners, invoke, true)
	}

	// Queued even with no channel listeners: a listener set is snapshotted
	// when its event's turn comes, so a channel listener a segment listener
	// registers mid-delivery still receives this message, as in the reference.
	queueEvent(channel, &channel.channelMessageListeners, invoke, true)
} // end method deliver

func (channel *Channel) deliverPresence(message presenceNotifyMessage) {
	listeners := channel.presenceListeners[message.segmentID]

	if listeners == nil {
		return
	}

	event := PresenceEvent{
		SegmentID:      message.segmentID,
		TokenReference: message.tokenReference,
		ConnectionID:   message.connectionID,
		Joined:         message.joined,
		Timestamp:      message.timestamp,
	}

	queueEvent(channel, listeners, func(listener func(PresenceEvent)) { listener(event) }, true)
} // end method deliverPresence

// receiveServerError reports an error frame once, every field as sent, and
// leaves the connection up (ERR-01).
func (channel *Channel) receiveServerError(message errorMessage) {
	serverError := &ServerError{
		Type:     ServerErrorType(message.errorType),
		SubType:  message.subType,
		Message:  string(message.message),
		Resource: message.resource,
	}

	// A presence query error names its query by request id and answers that
	// query alone. A stale id belongs to a query that was already rejected
	// and reported, so it is dropped (QUERY-01).
	if message.subType == presenceListCommand {
		if pending := channel.pendingPresence; pending != nil && message.resource == pending.requestID {
			channel.rejectPendingPresence(serverError)
		}

		return
	}

	if serverError.Type == RateLimitError {
		channel.queue.receiveRateLimit()
	}

	// A publish refused for its size names itself by message id; the other
	// commands in its frame ran (BATCH-01).
	if messageID, ok := message.resource.(string); ok && serverError.Type == MessageSizeLimitError && message.subType == "PUB" {
		channel.queue.forgetRefused(messageID)
	}

	channel.queueError(serverError)
} // end method receiveServerError

func (channel *Channel) receivePresenceResponse(message presenceListMessage) {
	pending := channel.pendingPresence

	// A response carrying any other request id answers a query that already
	// failed, so it is dropped; a pending query keeps waiting for its own.
	if pending == nil || message.requestID != pending.requestID {
		return
	}

	channel.takePendingPresence()
	pending.result <- presenceResult{page: PresencePage{
		SegmentID:   message.segmentID,
		Total:       message.total,
		PerPage:     message.perPage,
		CurrentPage: message.currentPage,
		From:        message.from,
		To:          message.to,
		Connections: message.connections,
	}}
} // end method receivePresenceResponse

func (channel *Channel) takePendingPresence() *presenceQuery {
	pending := channel.pendingPresence

	if pending != nil {
		channel.pendingPresence = nil
		pending.timer.Stop()
	}

	return pending
} // end method takePendingPresence

func (channel *Channel) rejectPendingPresence(err error) {
	if pending := channel.takePendingPresence(); pending != nil {
		pending.result <- presenceResult{err: err}
	}
} // end method rejectPendingPresence

func errClosedBeforeSent() error {
	return newError(ErrCancelled, "Channel closed before the publish was sent.")
} // end function errClosedBeforeSent

// receiveSocketFailure starts recovery when the channel's own socket closed
// or failed, and reports whether that queued events. The caller holds the
// mutex.
