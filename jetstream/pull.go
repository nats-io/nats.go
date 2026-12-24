// Copyright 2022-2025 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package jetstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/internal/parser"
	"github.com/nats-io/nats.go/internal/syncx"
	"github.com/nats-io/nuid"
)

type (
	// MessagesContext supports iterating over a messages on a stream.
	// It is returned by [Consumer.Messages] method.
	MessagesContext interface {
		// Next retrieves next message on a stream. If MessagesContext is closed
		// (either stopped or drained), Next will return ErrMsgIteratorClosed
		// error. An optional timeout or context can be provided using NextOpt
		// options. If none are provided, Next will block indefinitely until a
		// message is available, iterator is closed or a heartbeat error occurs.
		//
		// If a pull request exceeds one of the consumer's limits, Next returns
		// ErrMaxRequestExceeded. The error is not terminal: the pull is retried
		// every 2x heartbeat, and messages arrive once the limit is raised.
		Next(opts ...NextOpt) (Msg, error)

		// Stop unsubscribes from the stream and cancels subscription. Calling
		// Next after calling Stop will return ErrMsgIteratorClosed error.
		// All messages that are already in the buffer are discarded.
		Stop()

		// Drain unsubscribes from the stream and cancels subscription. All
		// messages that are already in the buffer will be available on
		// subsequent calls to Next. After the buffer is drained, Next will
		// return ErrMsgIteratorClosed error.
		Drain()
	}

	// ConsumeContext supports processing incoming messages from a stream.
	// It is returned by [Consumer.Consume] method.
	ConsumeContext interface {
		// Stop unsubscribes from the stream and cancels subscription.
		// No more messages will be received after calling this method.
		// All messages that are already in the buffer are discarded.
		Stop()

		// Drain unsubscribes from the stream and cancels subscription.
		// All messages that are already in the buffer will be processed in callback function.
		Drain()

		// Closed returns a channel that is closed when the consuming is
		// fully stopped/drained. When the channel is closed, no more messages
		// will be received and processing is complete.
		Closed() <-chan struct{}
	}

	// MessageHandler is a handler function used as callback in [Consume].
	MessageHandler func(msg Msg)

	// PullConsumeOpt represent additional options used in [Consume] for pull consumers.
	PullConsumeOpt interface {
		configureConsume(*consumeOpts) error
	}

	// PullMessagesOpt represent additional options used in [Messages] for pull consumers.
	PullMessagesOpt interface {
		configureMessages(*consumeOpts) error
	}

	pullConsumer struct {
		sync.Mutex
		js      *jetStream
		stream  string
		durable bool
		name    string
		info    atomic.Pointer[ConsumerInfo]
		subs    syncx.Map[string, *pullSubscription]
		pinID   atomic.Pointer[string]

		// checkingResource is set while a check started by
		// startResourceCheck runs, so the subscriptions of this handle run
		// one check at a time.
		checkingResource atomic.Bool
		// nextResourceCheck is the time, in Unix nanoseconds, before which
		// no new check starts: one heartbeat interval after the last check
		// ended.
		nextResourceCheck atomic.Int64
	}

	pullRequest struct {
		Expires       time.Duration   `json:"expires,omitempty"`
		Batch         int             `json:"batch,omitempty"`
		MaxBytes      int             `json:"max_bytes,omitempty"`
		NoWait        bool            `json:"no_wait,omitempty"`
		Heartbeat     time.Duration   `json:"idle_heartbeat,omitempty"`
		MinPending    int64           `json:"min_pending,omitempty"`
		MinAckPending int64           `json:"min_ack_pending,omitempty"`
		PinID         string          `json:"id,omitempty"`
		Group         string          `json:"group,omitempty"`
		Priority      uint8           `json:"priority,omitempty"`
		ctx           context.Context `json:"-"`
		maxWaitSet    bool            `json:"-"`
		allowMaxBytes bool            `json:"-"`
	}

	consumeOpts struct {
		Expires                 time.Duration
		MaxMessages             int
		MaxBytes                int
		LimitSize               bool
		MinPending              int64
		MinAckPending           int64
		Priority                uint8
		Group                   string
		Heartbeat               time.Duration
		ErrHandler              ConsumeErrHandler
		ReportMissingHeartbeats bool
		ThresholdMessages       int
		ThresholdBytes          int
		StopAfter               int
		AbortOnMissingResource  bool
		notifyOnReconnect       bool
		// noResourceCheck turns the check for a missing consumer or stream
		// off, for the ordered consumer, which replaces its consumer itself.
		noResourceCheck bool
	}

	ConsumeErrHandlerFunc func(consumeCtx ConsumeContext, err error)

	pullSubscription struct {
		sync.Mutex
		id                string
		consumer          *pullConsumer
		subscription      *nats.Subscription
		msgs              chan *nats.Msg
		msgsClosed        atomic.Uint32
		errs              chan error
		pending           pendingMsgs
		hbMonitor         *hbMonitor
		closed            atomic.Uint32
		draining          atomic.Uint32
		done              chan struct{}
		connStatusChanged chan nats.Status
		fetchNext         chan *pullRequest
		consumeOpts       *consumeOpts
		delivered         int
		closedCh          chan struct{}
		// retryAt is set while the last pull was rejected over a consumer
		// limit: the silence that follows is expected, and the pull is
		// retried then.
		retryAt time.Time
		// set by Consume once anything but a 503 arrives, as everything else
		// comes from the consumer, while a 503 means no consumer served the pull
		reachedConsumer atomic.Bool
		// activity counts messages other than a 503, so a resource check can
		// tell whether the consumer was heard from after it started.
		activity atomic.Uint64
		// noResponders counts 503s in a row: any other message resets it.
		noResponders atomic.Uint32
	}

	pendingMsgs struct {
		msgCount  int
		byteCount int
	}

	MessageBatch interface {
		Messages() <-chan Msg
		Error() error
	}

	fetchResult struct {
		sync.Mutex
		msgs chan Msg
		err  error
		done bool
		sseq uint64
	}

	FetchOpt func(*pullRequest) error

	hbMonitor struct {
		timer  *time.Timer
		closed bool
		sync.Mutex
	}

	// NextOpt is an option for configuring the behavior of MessagesContext.Next.
	NextOpt interface {
		configureNext(*nextOpts)
	}

	nextOpts struct {
		timeout time.Duration
		ctx     context.Context
	}
)

const (
	DefaultMaxMessages       = 500
	DefaultExpires           = 30 * time.Second
	defaultBatchMaxBytesOnly = 1_000_000
	unset                    = -1
)

// Consume can be used to continuously receive messages and handle them
// with the provided callback function. Consume cannot be used concurrently
// when using ordered consumer.
//
// See [Consumer.Consume] for more details.
func (p *pullConsumer) Consume(handler MessageHandler, opts ...PullConsumeOpt) (ConsumeContext, error) {
	if handler == nil {
		return nil, ErrHandlerRequired
	}
	info := p.info.Load()
	consumeOpts, err := parseConsumeOpts(false, &info.Config, opts...)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrInvalidOption, err)
	}
	if consumeOpts.ErrHandler == nil && !consumeOpts.AbortOnMissingResource {
		// Nothing would see the result of a check, so do not spend a
		// consumer info request on it.
		consumeOpts.noResourceCheck = true
	}

	priorityGroups := info.Config.PriorityGroups
	if len(priorityGroups) != 0 {
		if consumeOpts.Group == "" {
			return nil, fmt.Errorf("%w: %s", ErrInvalidOption, "priority group is required for priority consumer")
		}

		if !slices.Contains(priorityGroups, consumeOpts.Group) {
			return nil, fmt.Errorf("%w: %s", ErrInvalidOption, "invalid priority group")
		}
	} else if consumeOpts.Group != "" {
		return nil, fmt.Errorf("%w: %s", ErrInvalidOption, "priority group is not supported for this consumer")
	}

	p.Lock()

	subject := p.js.apiSubject(fmt.Sprintf(apiRequestNextT, p.stream, p.name))

	consumeID := nuid.Next()
	sub := &pullSubscription{
		id:          consumeID,
		consumer:    p,
		errs:        make(chan error, 10),
		done:        make(chan struct{}, 1),
		fetchNext:   make(chan *pullRequest, 1),
		consumeOpts: consumeOpts,
	}
	sub.connStatusChanged = p.js.conn.StatusChanged(nats.CONNECTED, nats.RECONNECTING, nats.CLOSED)

	sub.hbMonitor = sub.scheduleHeartbeatCheck(consumeOpts.Heartbeat)

	p.subs.Store(sub.id, sub)
	p.Unlock()

	internalHandler := func(msg *nats.Msg) {
		if sub.hbMonitor != nil {
			sub.hbMonitor.Stop()
		}
		userMsg, msgErr := checkMsg(msg)
		if !errors.Is(msgErr, nats.ErrNoResponders) {
			sub.activity.Add(1)
			sub.noResponders.Store(0)
			if !sub.reachedConsumer.Load() {
				sub.reachedConsumer.Store(true)
			}
		}
		if !userMsg && msgErr == nil {
			if sub.hbMonitor != nil {
				sub.hbMonitor.Reset(2 * consumeOpts.Heartbeat)
			}
			return
		}
		if !userMsg {
			// heartbeat message
			if msgErr == nil {
				return
			}

			sub.Lock()
			termErr, notifyErr := sub.handleStatusMsg(msg, msgErr)
			if termErr == nil {
				sub.checkPending()
				if sub.hbMonitor != nil {
					sub.hbMonitor.Reset(2 * consumeOpts.Heartbeat)
				}
			}
			sub.Unlock()

			if sub.consumeOpts.ErrHandler != nil && notifyErr != nil {
				sub.consumeOpts.ErrHandler(sub, notifyErr)
			}
			if errors.Is(notifyErr, nats.ErrNoResponders) {
				sub.startResourceCheck()
			}
			if termErr != nil {
				if sub.closed.Load() == 1 {
					return
				}
				if sub.consumeOpts.ErrHandler != nil {
					sub.consumeOpts.ErrHandler(sub, termErr)
				}
				sub.Stop()
			}
			return
		}
		if pinId := msg.Header.Get("Nats-Pin-Id"); pinId != "" {
			p.setPinID(pinId)
		}
		handler(p.js.toJSMsg(msg))
		sub.Lock()
		sub.decrementPendingMsgs(msg)
		sub.incrementDeliveredMsgs()
		sub.checkPending()
		if sub.hbMonitor != nil {
			sub.hbMonitor.Reset(2 * consumeOpts.Heartbeat)
		}
		sub.Unlock()

		if sub.consumeOpts.StopAfter > 0 && sub.consumeOpts.StopAfter == sub.delivered {
			sub.Stop()
		}
	}
	inbox := p.js.conn.NewInbox()
	sub.subscription, err = p.js.conn.Subscribe(inbox, internalHandler)
	if err != nil {
		p.subs.Delete(sub.id)
		p.js.conn.RemoveStatusListener(sub.connStatusChanged)
		if sub.hbMonitor != nil {
			sub.hbMonitor.Close()
		}
		return nil, err
	}
	sub.subscription.SetClosedHandler(func(sid string) func(string) {
		return func(subject string) {
			p.subs.Delete(sid)
			sub.draining.CompareAndSwap(1, 0)
			sub.Lock()
			if sub.closedCh != nil {
				close(sub.closedCh)
				sub.closedCh = nil
			}
			sub.Unlock()
		}
	}(sub.id))

	sub.Lock()
	// initial pull
	sub.resetPendingMsgs()
	if err := sub.pull(&pullRequest{
		Expires:       consumeOpts.Expires,
		Batch:         sub.pending.msgCount,
		MaxBytes:      consumeOpts.MaxBytes,
		Heartbeat:     consumeOpts.Heartbeat,
		MinPending:    consumeOpts.MinPending,
		MinAckPending: consumeOpts.MinAckPending,
		Priority:      consumeOpts.Priority,
		Group:         consumeOpts.Group,
		PinID:         p.getPinID(),
	}, subject); err != nil {
		sub.errs <- err
	}
	sub.Unlock()

	go func() {
		isConnected := true
		for {
			if sub.closed.Load() == 1 {
				return
			}
			select {
			case status, ok := <-sub.connStatusChanged:
				if !ok {
					continue
				}
				switch status {
				case nats.RECONNECTING:
					if sub.hbMonitor != nil {
						sub.hbMonitor.Stop()
					}
					isConnected = false
				case nats.CONNECTED:
					sub.Lock()
					if !isConnected {
						isConnected = true
						if sub.consumeOpts.notifyOnReconnect {
							sub.errs <- errConnected
						}

						sub.resetPendingMsgs()
						sub.requestNext(&pullRequest{
							Expires:       sub.consumeOpts.Expires,
							Batch:         sub.pending.msgCount,
							MaxBytes:      sub.consumeOpts.MaxBytes,
							Heartbeat:     sub.consumeOpts.Heartbeat,
							MinPending:    sub.consumeOpts.MinPending,
							MinAckPending: sub.consumeOpts.MinAckPending,
							Priority:      sub.consumeOpts.Priority,
							Group:         sub.consumeOpts.Group,
							PinID:         p.getPinID(),
						})
						if sub.hbMonitor != nil {
							sub.hbMonitor.Reset(2 * sub.consumeOpts.Heartbeat)
						}
					}
					sub.Unlock()

				case nats.CLOSED:
					sub.errs <- ErrConnectionClosed
				}
			case err := <-sub.errs:
				sub.Lock()
				rejected := !sub.retryAt.IsZero()
				if errors.Is(err, ErrNoHeartbeat) {
					sub.resetPendingMsgs()
					sub.requestNext(&pullRequest{
						Expires:       sub.consumeOpts.Expires,
						Batch:         sub.pending.msgCount,
						MaxBytes:      sub.consumeOpts.MaxBytes,
						Heartbeat:     sub.consumeOpts.Heartbeat,
						MinPending:    sub.consumeOpts.MinPending,
						MinAckPending: sub.consumeOpts.MinAckPending,
						Priority:      sub.consumeOpts.Priority,
						Group:         sub.consumeOpts.Group,
						PinID:         p.getPinID(),
					})
					if sub.hbMonitor != nil {
						sub.hbMonitor.Reset(2 * sub.consumeOpts.Heartbeat)
					}
				}
				sub.Unlock()
				// the rejection behind this silence was already reported
				if errors.Is(err, ErrNoHeartbeat) && rejected {
					continue
				}
				if sub.consumeOpts.ErrHandler != nil {
					sub.consumeOpts.ErrHandler(sub, err)
				}
				if errors.Is(err, ErrConnectionClosed) ||
					(sub.consumeOpts.AbortOnMissingResource && isResourceNotFound(err)) {
					sub.Stop()
				}
			case <-sub.done:
				return
			}
		}
	}()

	go sub.pullMessages(subject)

	return sub, nil
}

// resetPendingMsgs resets pending message count and byte count
// to the values set in consumeOpts, capped by the remaining StopAfter budget.
// lock should be held before calling this method
func (s *pullSubscription) resetPendingMsgs() {
	s.pending.msgCount = s.consumeOpts.MaxMessages
	if s.consumeOpts.StopAfter > 0 {
		s.pending.msgCount = min(s.pending.msgCount, s.consumeOpts.StopAfter-s.delivered)
	}
	s.pending.byteCount = s.consumeOpts.MaxBytes
}

// decrementPendingMsgs decrements pending message count and byte count
// lock should be held before calling this method
func (s *pullSubscription) decrementPendingMsgs(msg *nats.Msg) {
	s.pending.msgCount--
	if s.consumeOpts.MaxBytes != 0 && !s.consumeOpts.LimitSize {
		s.pending.byteCount -= msg.Size()
	}
}

// incrementDeliveredMsgs increments delivered message count
// lock should be held before calling this method
func (s *pullSubscription) incrementDeliveredMsgs() {
	s.delivered++
}

// checkPending verifies whether there are enough messages in
// the buffer to trigger a new pull request.
// lock should be held before calling this method
func (s *pullSubscription) checkPending() {
	// check if we went below any threshold
	// we don't want to track bytes threshold if either it's not set or we used
	// PullMaxMessagesWithBytesLimit
	if (s.pending.msgCount < s.consumeOpts.ThresholdMessages ||
		(s.pending.byteCount < s.consumeOpts.ThresholdBytes && s.consumeOpts.MaxBytes != 0 && !s.consumeOpts.LimitSize)) &&
		len(s.fetchNext) == 0 {

		var batchSize, maxBytes int
		batchSize = s.consumeOpts.MaxMessages - s.pending.msgCount
		if s.consumeOpts.MaxBytes != 0 {
			if s.consumeOpts.LimitSize {
				maxBytes = s.consumeOpts.MaxBytes
			} else {
				maxBytes = s.consumeOpts.MaxBytes - s.pending.byteCount
				// when working with max bytes only, always ask for full batch,
				// unless the consumer caps it: that would overfill the buffer
				if s.consumeOpts.MaxMessages == defaultBatchMaxBytesOnly {
					batchSize = s.consumeOpts.MaxMessages
				}
			}
		}
		if s.consumeOpts.StopAfter > 0 {
			batchSize = min(batchSize, s.consumeOpts.StopAfter-s.delivered-s.pending.msgCount)
		}
		if batchSize > 0 {
			pinID := ""
			if s.consumer != nil {
				pinID = s.consumer.getPinID()
			}
			s.requestNext(&pullRequest{
				Expires:       s.consumeOpts.Expires,
				Batch:         batchSize,
				MaxBytes:      maxBytes,
				Heartbeat:     s.consumeOpts.Heartbeat,
				PinID:         pinID,
				Group:         s.consumeOpts.Group,
				MinPending:    s.consumeOpts.MinPending,
				MinAckPending: s.consumeOpts.MinAckPending,
				Priority:      s.consumeOpts.Priority,
			})

			if s.consumeOpts.StopAfter > 0 {
				s.pending.msgCount += batchSize
			} else {
				s.pending.msgCount = s.consumeOpts.MaxMessages
			}
			s.pending.byteCount = s.consumeOpts.MaxBytes
		}
	}
}

// requestNext queues req for pullMessages, giving up once the
// subscription is done.
// lock should be held before calling this method
func (s *pullSubscription) requestNext(req *pullRequest) {
	s.retryAt = time.Time{}
	select {
	case s.fetchNext <- req:
	case <-s.done:
	}
}

// Messages returns MessagesContext, allowing continuously iterating
// over messages on a stream. Messages cannot be used concurrently
// when using ordered consumer.
//
// See [Consumer.Messages] for more details.
func (p *pullConsumer) Messages(opts ...PullMessagesOpt) (MessagesContext, error) {
	info := p.info.Load()
	consumeOpts, err := parseMessagesOpts(false, &info.Config, opts...)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrInvalidOption, err)
	}

	priorityGroups := info.Config.PriorityGroups
	if len(priorityGroups) != 0 {
		if consumeOpts.Group == "" {
			return nil, fmt.Errorf("%w: %s", ErrInvalidOption, "priority group is required for priority consumer")
		}

		if !slices.Contains(priorityGroups, consumeOpts.Group) {
			return nil, fmt.Errorf("%w: %s", ErrInvalidOption, "invalid priority group")
		}
	} else if consumeOpts.Group != "" {
		return nil, fmt.Errorf("%w: %s", ErrInvalidOption, "priority group is not supported for this consumer")
	}

	p.Lock()
	subject := p.js.apiSubject(fmt.Sprintf(apiRequestNextT, p.stream, p.name))

	msgs := make(chan *nats.Msg, consumeOpts.MaxMessages)

	consumeID := nuid.Next()
	sub := &pullSubscription{
		id:          consumeID,
		consumer:    p,
		done:        make(chan struct{}, 1),
		msgs:        msgs,
		errs:        make(chan error, 10),
		fetchNext:   make(chan *pullRequest, 1),
		consumeOpts: consumeOpts,
	}
	sub.connStatusChanged = p.js.conn.StatusChanged(nats.CONNECTED, nats.RECONNECTING)
	inbox := p.js.conn.NewInbox()
	sub.subscription, err = p.js.conn.ChanSubscribe(inbox, sub.msgs)
	if err != nil {
		p.Unlock()
		p.js.conn.RemoveStatusListener(sub.connStatusChanged)
		return nil, err
	}
	sub.subscription.SetClosedHandler(func(sid string) func(string) {
		return func(subject string) {
			if sub.draining.Load() != 1 {
				// if we're not draining, subscription can be closed as soon
				// as closed handler is called
				// otherwise, we need to wait until all messages are drained
				// in Next
				p.subs.Delete(sid)
			}
			sub.closeMsgs()
		}
	}(sub.id))

	p.subs.Store(sub.id, sub)
	p.Unlock()

	go sub.pullMessages(subject)

	go func() {
		// Connection state is tracked here, for the lifetime of the
		// iterator, rather than inside Next: a reconnect that completes
		// between two Next calls (for example when Next is driven with a
		// short NextMaxWait) must still reset the pull request accounting,
		// otherwise no new pull request is ever sent and the iterator goes
		// silent on a healthy connection.
		isConnected := true
		for {
			select {
			case status, ok := <-sub.connStatusChanged:
				if !ok {
					return
				}
				switch status {
				case nats.RECONNECTING:
					isConnected = false
					select {
					case sub.errs <- errDisconnected:
					case <-sub.done:
						return
					}
				case nats.CONNECTED:
					if isConnected {
						continue
					}
					isConnected = true
					select {
					case sub.errs <- errConnected:
					case <-sub.done:
						return
					}
				}
			case <-sub.done:
				return
			}
		}
	}()

	return sub, nil
}

var (
	errConnected    = errors.New("connected")
	errDisconnected = errors.New("disconnected")
)

// Next retrieves next message on a stream. If MessagesContext is closed
// (either stopped or drained), Next will return ErrMsgIteratorClosed
// error. An optional timeout or context can be provided using NextOpt
// options. If none are provided, Next will block indefinitely until a
// message is available, iterator is closed or a heartbeat error occurs.
func (s *pullSubscription) Next(opts ...NextOpt) (Msg, error) {
	var nextOpts nextOpts
	for _, opt := range opts {
		opt.configureNext(&nextOpts)
	}

	if nextOpts.timeout > 0 && nextOpts.ctx != nil {
		return nil, fmt.Errorf("%w: cannot specify both NextMaxWait and NextContext", ErrInvalidOption)
	}

	// Create timeout channel if needed
	var timeoutCh <-chan time.Time
	if nextOpts.timeout > 0 {
		timer := time.NewTimer(nextOpts.timeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}

	// Use context if provided
	var ctxDone <-chan struct{}
	if nextOpts.ctx != nil {
		ctxDone = nextOpts.ctx.Done()
	}

	s.Lock()
	defer s.Unlock()
	// closed has to be read before draining, see Drain.
	closed := s.closed.Load() == 1
	drainMode := s.draining.Load() == 1
	if closed && !drainMode {
		// Check if iterator was closed due to connection closure
		if s.consumer.js.conn.IsClosed() {
			return nil, fmt.Errorf("%w: %w", ErrMsgIteratorClosed, ErrConnectionClosed)
		}
		return nil, ErrMsgIteratorClosed
	}
	hbMonitor := s.scheduleHeartbeatCheck(s.consumeOpts.Heartbeat)
	defer func() {
		if hbMonitor != nil {
			hbMonitor.Stop()
		}
	}()

	if s.consumeOpts.StopAfter > 0 && s.delivered >= s.consumeOpts.StopAfter {
		s.Stop()
		return nil, ErrMsgIteratorClosed
	}

	for {
		// A rejected pull is retried at retryAt, which also holds for a
		// NextMaxWait shorter than the heartbeat. Buffered messages are read
		// first: a new pull would not leave room for them.
		if !s.retryAt.IsZero() && len(s.msgs) == 0 && !time.Now().Before(s.retryAt) {
			s.pending = pendingMsgs{}
			if hbMonitor != nil {
				hbMonitor.Reset(2 * s.consumeOpts.Heartbeat)
			}
		}
		s.checkPending()
		// Still waiting for the retry: no heartbeat is expected until then.
		var retry <-chan time.Time
		if !s.retryAt.IsZero() {
			retry = time.After(time.Until(s.retryAt))
			if hbMonitor != nil {
				hbMonitor.Stop()
			}
		}
		select {
		case <-retry:
		case msg, ok := <-s.msgs:
			if !ok {
				// if msgs channel is closed, it means that subscription was either drained or stopped
				// or that the connection was closed. In the latter case
				// nothing called Stop, so stop here to let pullMessages
				// and the status goroutine exit. It is a no-op otherwise.
				s.Stop()
				s.consumer.subs.Delete(s.id)
				s.draining.CompareAndSwap(1, 0)
				// Check if iterator was closed due to connection closure
				if s.consumer.js.conn.IsClosed() {
					return nil, fmt.Errorf("%w: %w", ErrMsgIteratorClosed, ErrConnectionClosed)
				}
				return nil, ErrMsgIteratorClosed
			}
			if hbMonitor != nil {
				hbMonitor.Reset(2 * s.consumeOpts.Heartbeat)
			}
			if !s.retryAt.IsZero() {
				s.retryAt = time.Now().Add(2 * s.consumeOpts.Heartbeat)
			}
			userMsg, msgErr := checkMsg(msg)
			if !errors.Is(msgErr, nats.ErrNoResponders) {
				s.activity.Add(1)
				s.noResponders.Store(0)
			}
			if !userMsg {
				// heartbeat message
				if msgErr == nil {
					continue
				}
				termErr, notifyErr := s.handleStatusMsg(msg, msgErr)
				if termErr != nil {
					s.Stop()
					return nil, termErr
				}
				if errors.Is(notifyErr, nats.ErrNoResponders) {
					s.startResourceCheck()
				}
				if errors.Is(notifyErr, ErrMaxRequestExceeded) {
					return nil, notifyErr
				}
				continue
			}
			if pinId := msg.Header.Get("Nats-Pin-Id"); pinId != "" {
				s.consumer.setPinID(pinId)
			}
			s.decrementPendingMsgs(msg)
			s.incrementDeliveredMsgs()
			return s.consumer.js.toJSMsg(msg), nil
		case err := <-s.errs:
			if isResourceNotFound(err) {
				if s.consumeOpts.AbortOnMissingResource {
					s.Stop()
				}
				return nil, err
			}
			if errors.Is(err, ErrNoHeartbeat) {
				s.pending.msgCount = 0
				s.pending.byteCount = 0
				if s.consumeOpts.ReportMissingHeartbeats {
					return nil, err
				}
				if hbMonitor != nil {
					hbMonitor.Reset(2 * s.consumeOpts.Heartbeat)
				}
			}
			if errors.Is(err, errConnected) {
				// errConnected is only sent for a CONNECTED that follows a
				// RECONNECTING, so this is always a real reconnect: the pull
				// request parked on the previous server is gone and a new one
				// has to be issued.
				if s.consumeOpts.notifyOnReconnect {
					return nil, errConnected
				}
				s.pending.msgCount = 0
				s.pending.byteCount = 0
				if hbMonitor != nil {
					hbMonitor.Reset(2 * s.consumeOpts.Heartbeat)
				}
			}
			if errors.Is(err, errDisconnected) {
				// the reconnect sends a new pull, so drop a pending retry
				s.retryAt = time.Time{}
				if hbMonitor != nil {
					hbMonitor.Stop()
				}
			}
		case <-timeoutCh:
			return nil, nats.ErrTimeout
		case <-ctxDone:
			return nil, nextOpts.ctx.Err()
		}
	}
}

// handleStatusMsg processes a status message from the server.
// It returns a terminal error (caller should stop) and a non-terminal
// error to notify the user about via ErrHandler. The caller should invoke
// ErrHandler outside the lock to avoid deadlocks.
func (s *pullSubscription) handleStatusMsg(msg *nats.Msg, msgErr error) (error, error) {
	if !errors.Is(msgErr, nats.ErrTimeout) && !errors.Is(msgErr, ErrMaxBytesExceeded) && !errors.Is(msgErr, ErrBatchCompleted) {
		if errors.Is(msgErr, ErrConsumerDeleted) || errors.Is(msgErr, ErrBadRequest) {
			return msgErr, nil
		}
		if errors.Is(msgErr, ErrMaxRequestExceeded) {
			s.retryAt = time.Now().Add(2 * s.consumeOpts.Heartbeat)
		}
		if errors.Is(msgErr, ErrPinIDMismatch) {
			s.consumer.setPinID("")
			s.pending.msgCount = 0
			s.pending.byteCount = 0
		}
		if errors.Is(msgErr, ErrConsumerLeadershipChanged) {
			s.pending.msgCount = 0
			s.pending.byteCount = 0
		}
		return nil, msgErr
	}
	msgsLeft, bytesLeft, err := parsePending(msg)
	if err != nil {
		return err, nil
	}
	s.pending.msgCount -= msgsLeft
	if s.pending.msgCount < 0 {
		s.pending.msgCount = 0
	}
	if s.consumeOpts.MaxBytes > 0 && !s.consumeOpts.LimitSize {
		s.pending.byteCount -= bytesLeft
		if s.pending.byteCount < 0 {
			s.pending.byteCount = 0
		}
	}
	return nil, nil
}

// startResourceCheck checks in the background whether the consumer and its
// stream still exist, once a second pull request in a row got a no responders
// status: a live consumer gives a 503 on a restart or leader election, and
// most of those are gone by the next pull. The subscriptions of one consumer
// handle run at most one check at a time, and start one at most once per
// heartbeat interval after the last one ended, since anything that can
// publish to the pull inbox can send a 503.
func (s *pullSubscription) startResourceCheck() {
	if s.consumeOpts.noResourceCheck || s.closed.Load() == 1 {
		return
	}
	if s.noResponders.Add(1) < 2 {
		return
	}
	p := s.consumer
	if !p.checkingResource.CompareAndSwap(false, true) {
		return
	}
	if time.Now().UnixNano() < p.nextResourceCheck.Load() {
		p.checkingResource.Store(false)
		return
	}
	go p.checkResource(s.consumeOpts.Heartbeat)
}

// checkResource asks the server for the consumer info, after a random delay
// of up to one heartbeat interval: clients that got their 503s together
// would otherwise all send it at the same moment. If the consumer or its
// stream is not found, it reports ErrConsumerNotFound or ErrStreamNotFound to
// every subscription of this handle that runs the check, unless the
// subscription got a message since the check started, which means the
// consumer is back.
func (p *pullConsumer) checkResource(hb time.Duration) {
	defer func() {
		p.nextResourceCheck.Store(time.Now().Add(hb).UnixNano())
		p.checkingResource.Store(false)
	}()

	type subActivity struct {
		sub      *pullSubscription
		activity uint64
	}
	var subs []subActivity
	p.subs.Range(func(_ string, sub *pullSubscription) bool {
		if !sub.consumeOpts.noResourceCheck {
			subs = append(subs, subActivity{sub, sub.activity.Load()})
		}
		return true
	})
	// waiting drops the subscriptions that are closed or heard from the
	// consumer since the check started.
	waiting := func() {
		subs = slices.DeleteFunc(subs, func(s subActivity) bool {
			return s.sub.closed.Load() == 1 || s.sub.activity.Load() != s.activity
		})
	}
	if hb > 0 {
		time.Sleep(rand.N(hb))
	}
	if waiting(); len(subs) == 0 {
		return
	}

	resp, err := p.infoRequest(context.Background())
	if err != nil || resp.Error == nil {
		// Any other result, such as a timeout or no responders while the
		// server is still recovering, leaves the subscriptions running.
		return
	}
	var gone error
	switch resp.Error.ErrorCode {
	case JSErrCodeConsumerNotFound:
		gone = ErrConsumerNotFound
	case JSErrCodeStreamNotFound:
		gone = ErrStreamNotFound
	default:
		return
	}
	waiting()
	for _, s := range subs {
		// Do not block: the next 503 starts a new check if this one is
		// dropped because errs is full.
		select {
		case s.sub.errs <- gone:
		default:
		}
	}
}

// isResourceNotFound reports whether err was reported by checkResource.
func isResourceNotFound(err error) bool {
	return errors.Is(err, ErrConsumerNotFound) || errors.Is(err, ErrStreamNotFound)
}

func (hb *hbMonitor) Stop() {
	hb.Lock()
	hb.timer.Stop()
	hb.Unlock()
}

// Reset re-arms the heartbeat timer. It is a no-op once the monitor
// has been closed.
func (hb *hbMonitor) Reset(dur time.Duration) {
	hb.Lock()
	if !hb.closed {
		hb.timer.Reset(dur)
	}
	hb.Unlock()
}

// Close stops the heartbeat timer for good. Unlike Stop, which only
// pauses the timer, a closed monitor can no longer be re-armed by Reset,
// so a message handler or status goroutine still in flight when the
// subscription ends cannot schedule the timer again. A pending timer
// keeps the subscription (and through it the connection) reachable.
func (hb *hbMonitor) Close() {
	hb.Lock()
	hb.closed = true
	hb.timer.Stop()
	hb.Unlock()
}

// Stop unsubscribes from the stream and cancels subscription. Calling
// Next after calling Stop will return ErrMsgIteratorClosed error.
// All messages that are already in the buffer are discarded.
func (s *pullSubscription) Stop() {
	if !s.closed.CompareAndSwap(0, 1) {
		return
	}
	close(s.done)
}

// Drain unsubscribes from the stream and cancels subscription. All
// messages that are already in the buffer will be available on
// subsequent calls to Next. After the buffer is drained, Next will
// return ErrMsgIteratorClosed error.
func (s *pullSubscription) Drain() {
	if s.closed.Load() == 1 {
		return
	}
	// draining is set before closed so that anyone who sees the
	// subscription closed by Drain also sees it draining, rather than
	// treating it as stopped and discarding buffered messages.
	s.draining.Store(1)
	if !s.closed.CompareAndSwap(0, 1) {
		return
	}
	close(s.done)
}

// Closed returns a channel that is closed when consuming is
// fully stopped/drained. When the channel is closed, no more messages
// will be received and processing is complete.
func (s *pullSubscription) Closed() <-chan struct{} {
	s.Lock()
	defer s.Unlock()
	closedCh := s.closedCh
	if closedCh == nil {
		closedCh = make(chan struct{})
		s.closedCh = closedCh
	}
	if !s.subscription.IsValid() {
		close(s.closedCh)
		s.closedCh = nil
	}
	return closedCh
}

// Fetch sends a single request to retrieve given number of messages.
// It will wait up to provided expiry time if not all messages are available.
func (p *pullConsumer) Fetch(batch int, opts ...FetchOpt) (MessageBatch, error) {
	return p.fetchWithOpts(batch, true, opts...)
}

func (p *pullConsumer) fetchWithOpts(batch int, allowMaxBytes bool, opts ...FetchOpt) (MessageBatch, error) {
	req := &pullRequest{
		Batch:         batch,
		Expires:       unset,
		Heartbeat:     unset,
		allowMaxBytes: allowMaxBytes,
	}
	for _, opt := range opts {
		if err := opt(req); err != nil {
			return nil, err
		}
	}

	if req.ctx != nil && req.maxWaitSet {
		return nil, fmt.Errorf("%w: cannot specify both FetchContext and FetchMaxWait", ErrInvalidOption)
	}

	if err := req.setExpiryDefaults(&p.info.Load().Config); err != nil {
		return nil, err
	}

	return p.fetch(req)
}

// FetchBytes is used to retrieve up to a provided bytes from the stream.
func (p *pullConsumer) FetchBytes(maxBytes int, opts ...FetchOpt) (MessageBatch, error) {
	limits := &p.info.Load().Config
	req := &pullRequest{
		Batch:     cappedBatch(defaultBatchMaxBytesOnly, limits),
		MaxBytes:  maxBytes,
		Expires:   unset,
		Heartbeat: unset,
	}
	for _, opt := range opts {
		if err := opt(req); err != nil {
			return nil, err
		}
	}

	if req.ctx != nil && req.maxWaitSet {
		return nil, fmt.Errorf("%w: cannot specify both FetchContext and FetchMaxWait", ErrInvalidOption)
	}

	if err := req.setExpiryDefaults(limits); err != nil {
		return nil, err
	}

	return p.fetch(req)
}

// setExpiryDefaults fills in the expiry and heartbeat of a single pull request
// if the caller did not set them. The default expiry is capped at the
// consumer's MaxRequestExpires.
func (req *pullRequest) setExpiryDefaults(limits *ConsumerConfig) error {
	expiryCapped := false
	if req.Expires == unset {
		req.Expires, expiryCapped = cappedExpires(limits)
	}

	// if heartbeat was not explicitly set, set it to 5 seconds for longer pulls
	// and disable it for shorter pulls
	if req.Heartbeat == unset {
		if req.Expires >= 10*time.Second {
			req.Heartbeat = 5 * time.Second
		} else {
			req.Heartbeat = 0
		}
	}
	if expiryCapped {
		req.Heartbeat = min(req.Heartbeat, req.Expires/2)
	}
	if req.Expires < 2*req.Heartbeat {
		return fmt.Errorf("%w: expiry time should be at least 2 times the heartbeat", ErrInvalidOption)
	}
	return nil
}

// FetchNoWait sends a single request to retrieve given number of messages.
// FetchNoWait will only return messages that are available at the time of the
// request. It will not wait for more messages to arrive.
func (p *pullConsumer) FetchNoWait(batch int) (MessageBatch, error) {
	req := &pullRequest{
		Batch:  batch,
		NoWait: true,
	}

	return p.fetch(req)
}

func (p *pullConsumer) fetch(req *pullRequest) (MessageBatch, error) {
	resultBufferSize := req.Batch
	if req.MaxBytes > 0 {
		// Each message has a non-empty subject, so the byte limit is also
		// an upper bound on the message count. Keep enough result capacity
		// to finish the fetch even when the caller does not read the batch.
		resultBufferSize = min(resultBufferSize, req.MaxBytes)
	}
	res := &fetchResult{msgs: make(chan Msg, resultBufferSize)}
	sub := &pullSubscription{consumer: p}
	var expiryTimer, heartbeatTimer *time.Timer
	var stopContext func() bool
	var heartbeatDeadline time.Time
	var receivedMsgs, receivedBytes int

	// All callbacks and setup share the result lock. In particular, a reply
	// cannot finish the fetch before its subscription and timers are ready.
	res.Lock()
	defer res.Unlock()
	finish := func(err error) {
		if res.done {
			return
		}
		res.err = err
		res.done = true
		if expiryTimer != nil {
			expiryTimer.Stop()
		}
		if heartbeatTimer != nil {
			heartbeatTimer.Stop()
		}
		if stopContext != nil {
			stopContext()
		}
		if sub.subscription != nil {
			sub.subscription.Unsubscribe()
		}
		close(res.msgs)
	}

	inbox := p.js.conn.NewInbox()
	var err error
	sub.subscription, err = p.js.conn.Subscribe(inbox, func(msg *nats.Msg) {
		res.Lock()
		defer res.Unlock()
		if res.done {
			return
		}
		if heartbeatTimer != nil {
			heartbeatDeadline = time.Now().Add(2 * req.Heartbeat)
			heartbeatTimer.Reset(2 * req.Heartbeat)
		}
		userMsg, err := checkMsg(msg)
		if err != nil {
			if errors.Is(err, ErrPinIDMismatch) {
				p.setPinID("")
			}
			if errors.Is(err, nats.ErrTimeout) || errors.Is(err, ErrNoMessages) || errors.Is(err, ErrMaxBytesExceeded) {
				err = nil
			}
			finish(err)
			return
		}
		if !userMsg {
			return
		}
		if pinID := msg.Header.Get("Nats-Pin-Id"); pinID != "" {
			p.setPinID(pinID)
		}
		res.msgs <- p.js.toJSMsg(msg)
		tokens, err := parser.GetMetadataFields(msg.Reply)
		if err != nil {
			finish(fmt.Errorf("parsing message metadata: %s", err))
			return
		}
		res.sseq = parser.ParseNum(tokens[parser.AckStreamSeqTokenPos])
		receivedMsgs++
		if req.MaxBytes != 0 {
			receivedBytes += msg.Size()
		}
		if receivedMsgs == req.Batch || (req.MaxBytes != 0 && receivedBytes >= req.MaxBytes) {
			finish(nil)
		}
	})
	if err != nil {
		finish(err)
		return nil, err
	}
	// The pull request bounds the number and size of messages, so the
	// subscription can queue replies without a second fixed-size buffer.
	if err := sub.subscription.SetPendingLimits(-1, -1); err != nil {
		finish(err)
		return nil, err
	}
	req.PinID = p.getPinID()
	subject := p.js.apiSubject(fmt.Sprintf(apiRequestNextT, p.stream, p.name))
	if err := sub.pull(req, subject); err != nil {
		finish(err)
		return nil, err
	}
	expiryTimer = time.AfterFunc(req.Expires+time.Second, func() {
		res.Lock()
		defer res.Unlock()
		finish(nil)
	})
	if req.Heartbeat > 0 {
		heartbeatDeadline = time.Now().Add(2 * req.Heartbeat)
		heartbeatTimer = time.AfterFunc(2*req.Heartbeat, func() {
			res.Lock()
			defer res.Unlock()
			if res.done {
				return
			}
			// A reply may reset the deadline after this callback has started
			// but before it obtains the lock. Do not expire a refreshed fetch.
			if remaining := time.Until(heartbeatDeadline); remaining > 0 {
				heartbeatTimer.Reset(remaining)
				return
			}
			finish(ErrNoHeartbeat)
		})
	}
	if req.ctx != nil {
		stopContext = context.AfterFunc(req.ctx, func() {
			res.Lock()
			defer res.Unlock()
			finish(req.ctx.Err())
		})
	}
	return res, nil
}

func (fr *fetchResult) Messages() <-chan Msg {
	fr.Lock()
	defer fr.Unlock()
	return fr.msgs
}

func (fr *fetchResult) Error() error {
	fr.Lock()
	defer fr.Unlock()
	return fr.err
}

func (fr *fetchResult) closed() bool {
	fr.Lock()
	defer fr.Unlock()
	return fr.done
}

// Next is used to retrieve the next message from the stream. This
// method will block until the message is retrieved or timeout is
// reached.
func (p *pullConsumer) Next(opts ...FetchOpt) (Msg, error) {
	res, err := p.fetchWithOpts(1, false, opts...)
	if err != nil {
		return nil, err
	}
	msg := <-res.Messages()
	if msg != nil {
		return msg, nil
	}
	if res.Error() == nil {
		return nil, nats.ErrTimeout
	}
	return nil, res.Error()
}

func (s *pullSubscription) pullMessages(subject string) {
	for {
		select {
		case req := <-s.fetchNext:
			if err := s.pull(req, subject); err != nil {
				if errors.Is(err, ErrMsgIteratorClosed) {
					s.cleanup()
					return
				}
				// Do not block forever on a full errs channel once
				// nothing reads it; the next iteration will clean up.
				select {
				case s.errs <- err:
				case <-s.done:
				}
			}
		case <-s.done:
			s.cleanup()
			return
		}
	}
}

func (s *pullSubscription) closeMsgs() {
	if s.msgsClosed.CompareAndSwap(0, 1) {
		close(s.msgs)
	}
}

func (s *pullSubscription) scheduleHeartbeatCheck(dur time.Duration) *hbMonitor {
	if dur == 0 {
		return nil
	}
	return &hbMonitor{
		timer: time.AfterFunc(2*dur, func() {
			select {
			case s.errs <- ErrNoHeartbeat:
			case <-s.done:
			}
		}),
	}
}

func (s *pullSubscription) cleanup() {
	// For now this function does not need to hold the lock.
	// Holding the lock here might cause a deadlock if Next()
	// is already holding the lock and waiting.
	// The fields that are read (subscription, hbMonitor)
	// are read only (Only written on creation of pullSubscription).

	// The status listener and the heartbeat timer have to be released
	// even if the subscription is no longer valid (e.g. the connection
	// was closed before Stop or Drain was called). Otherwise the armed
	// timer keeps the subscription and the connection reachable until it
	// fires, and the listener stays registered on the connection.
	if s.consumer != nil {
		nc := s.consumer.js.conn
		nc.RemoveStatusListener(s.connStatusChanged)
	}
	if s.hbMonitor != nil {
		s.hbMonitor.Close()
	}
	if s.subscription == nil || !s.subscription.IsValid() {
		s.closed.Store(1)
		return
	}
	drainMode := s.draining.Load() == 1
	if drainMode {
		s.subscription.Drain()
	} else {
		s.subscription.Unsubscribe()
	}
	s.closed.Store(1)
}

// pull sends a pull request to the server and waits for messages using a subscription from [pullSubscription].
// Messages will be fetched up to given batch_size or until there are no more messages or timeout is returned
func (s *pullSubscription) pull(req *pullRequest, subject string) error {
	s.consumer.Lock()
	defer s.consumer.Unlock()
	if s.closed.Load() == 1 {
		return ErrMsgIteratorClosed
	}
	if req.Batch < 1 {
		return fmt.Errorf("%w: batch size must be at least 1", nats.ErrInvalidArg)
	}
	reqJSON, err := json.Marshal(req)
	if err != nil {
		return err
	}
	reply := s.subscription.Subject

	if err := s.consumer.js.conn.PublishRequest(subject, reply, reqJSON); err != nil {
		return err
	}
	return nil
}

func parseConsumeOpts(ordered bool, limits *ConsumerConfig, opts ...PullConsumeOpt) (*consumeOpts, error) {
	consumeOpts := &consumeOpts{
		MaxMessages:             unset,
		MaxBytes:                unset,
		Expires:                 unset,
		Heartbeat:               unset,
		ReportMissingHeartbeats: true,
		StopAfter:               unset,
	}
	for _, opt := range opts {
		if err := opt.configureConsume(consumeOpts); err != nil {
			return nil, err
		}
	}
	if err := consumeOpts.setDefaults(ordered, limits); err != nil {
		return nil, err
	}
	return consumeOpts, nil
}

func parseMessagesOpts(ordered bool, limits *ConsumerConfig, opts ...PullMessagesOpt) (*consumeOpts, error) {
	consumeOpts := &consumeOpts{
		MaxMessages:             unset,
		MaxBytes:                unset,
		Expires:                 unset,
		Heartbeat:               unset,
		ReportMissingHeartbeats: true,
		StopAfter:               unset,
	}
	for _, opt := range opts {
		if err := opt.configureMessages(consumeOpts); err != nil {
			return nil, err
		}
	}
	if err := consumeOpts.setDefaults(ordered, limits); err != nil {
		return nil, err
	}
	return consumeOpts, nil
}

// cappedBatch caps a default batch size at the consumer's MaxRequestBatch.
func cappedBatch(batch int, limits *ConsumerConfig) int {
	if limits.MaxRequestBatch > 0 {
		return min(batch, limits.MaxRequestBatch)
	}
	return batch
}

// cappedExpires returns the default expiry capped at the consumer's
// MaxRequestExpires, and whether it was capped.
func cappedExpires(limits *ConsumerConfig) (time.Duration, bool) {
	if limits.MaxRequestExpires > 0 && limits.MaxRequestExpires < DefaultExpires {
		return limits.MaxRequestExpires, true
	}
	return DefaultExpires, false
}

// setDefaults fills in defaults for options the caller did not set, capped at
// the consumer's request limits. Explicit values are kept as given.
func (consumeOpts *consumeOpts) setDefaults(ordered bool, limits *ConsumerConfig) error {
	if ordered && consumeOpts.AbortOnMissingResource {
		return errors.New("abort on missing resource is not supported for ordered consumers")
	}
	// we cannot use both max messages and max bytes unless we're using max bytes as fetch size limiter
	if consumeOpts.MaxBytes != unset && consumeOpts.MaxMessages != unset && !consumeOpts.LimitSize {
		return errors.New("only one of MaxMessages and MaxBytes can be specified")
	}
	if consumeOpts.MaxBytes != unset && !consumeOpts.LimitSize {
		// we used PullMaxBytes setting, set MaxMessages to a high value
		consumeOpts.MaxMessages = cappedBatch(defaultBatchMaxBytesOnly, limits)
	} else if consumeOpts.MaxMessages == unset {
		// otherwise, if max messages is not set, set it to default value
		consumeOpts.MaxMessages = cappedBatch(DefaultMaxMessages, limits)
	}
	// if user did not set max bytes, set it to 0
	if consumeOpts.MaxBytes == unset {
		consumeOpts.MaxBytes = 0
	}

	if consumeOpts.ThresholdMessages == 0 {
		// half of the max messages, rounded up
		consumeOpts.ThresholdMessages = int(math.Ceil(float64(consumeOpts.MaxMessages) / 2))
	}
	if consumeOpts.ThresholdBytes == 0 {
		// half of the max bytes, rounded up
		consumeOpts.ThresholdBytes = int(math.Ceil(float64(consumeOpts.MaxBytes) / 2))
	}

	expiryCapped := false
	if consumeOpts.Expires == unset {
		consumeOpts.Expires, expiryCapped = cappedExpires(limits)
	}

	// set default heartbeats
	if consumeOpts.Heartbeat == unset {
		// by default, use 50% of expiry time
		consumeOpts.Heartbeat = consumeOpts.Expires / 2
		if ordered {
			// for ordered consumers, the default heartbeat is 5 seconds
			if consumeOpts.Expires < 10*time.Second {
				consumeOpts.Heartbeat = consumeOpts.Expires / 2
			} else {
				consumeOpts.Heartbeat = 5 * time.Second
			}
		} else if consumeOpts.Heartbeat > 30*time.Second {
			// cap the heartbeat to 30 seconds
			consumeOpts.Heartbeat = 30 * time.Second
		}
	}
	if expiryCapped {
		consumeOpts.Heartbeat = min(consumeOpts.Heartbeat, consumeOpts.Expires/2)
	}
	if consumeOpts.Heartbeat > consumeOpts.Expires/2 {
		return fmt.Errorf("%w: the value of Heartbeat must be less than 50%% of expiry", ErrInvalidOption)
	}
	return nil
}

func (c *pullConsumer) getPinID() string {
	if pinID := c.pinID.Load(); pinID != nil {
		return *pinID
	}
	return ""
}

func (c *pullConsumer) setPinID(pinID string) {
	if c.getPinID() != pinID {
		c.pinID.Store(new(pinID))
	}
}
