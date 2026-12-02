// Copyright 2026 Synadia Communications Inc.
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

package sink

import (
	"errors"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/jsresource"
)

// The codes the Sink parks with (spec/sink.md, D-19). A reason is built
// from codes alone: never from a message's payload, headers or subject, nor
// from an error's text, which often quotes them.
const (
	// codeWriteFailed replaces an invalid Retry code.
	codeWriteFailed = "write-failed"
	// codeWriteRejected replaces an invalid Poison code.
	codeWriteRejected = "write-rejected"
	// codeNoOutcome parks on a message the Handler returned no Outcome for.
	codeNoOutcome = "no-outcome"
	// codeHandlerPanic parks on the first message of a batch whose Handler
	// call panicked.
	codeHandlerPanic = "handler-panic"
	// codeBudgetSpent prefixes the code of a batch still failing when its
	// retry budget is spent.
	codeBudgetSpent = "retry-budget-spent"

	// reasonAckFailed: acks have failed for a minute. It holds the messages
	// written but not acked, and names no message.
	reasonAckFailed = "ack-failed"
	// reasonConsumerGone: the durable, or its stream, was deleted. It holds
	// nothing.
	reasonConsumerGone = "consumer-gone"

	// Setup failures, which name no message. The error itself is logged.
	reasonDurableIncompatible = "durable-incompatible" // the durable, its stream or the spec can't be used as is
	reasonDurableDenied       = "durable-denied"       // the credential may not make a request setup needs
	reasonStreamNotFound      = "stream-not-found"     // the stream doesn't exist and isn't to be created
	reasonDurableUnavailable  = "durable-unavailable"  // any other failure, such as a timeout, for RetryBudget
	reasonSubscribeFailed     = "subscribe-failed"     // core NATS: the subscription failed
	reasonSubscribeDenied     = "subscribe-denied"     // core NATS: the credential may not subscribe

	// reasonConfigInvalid: the func NewFunc was given failed, or returned a
	// Config New refuses.
	reasonConfigInvalid = "config-invalid"

	// Pull failures that won't clear by waiting, which name no message.
	reasonPullDenied   = "pull-denied"   // the credential may not send the durable a pull request
	reasonPullRejected = "pull-rejected" // the server refused the pull, as for a bad request
)

// The counters the Sink keeps in the status document.
const (
	counterWritten        = "written"
	counterFiltered       = "filtered"
	counterRetried        = "retried"
	counterParked         = "parked"
	counterSkipped        = "skipped"
	counterAckErrors      = "ack_errors"
	counterProgressErrors = "progress_errors"
	counterPullErrors     = "pull_errors"
)

var counters = []string{
	counterWritten, counterFiltered, counterRetried, counterParked, counterSkipped,
	counterAckErrors, counterProgressErrors, counterPullErrors,
}

// validCode reports whether code is one or more codes joined by "/", each
// of lowercase ASCII letters, digits and "-" (D-19).
func validCode(code string) bool {
	if code == "" {
		return false
	}
	for part := range strings.SplitSeq(code, "/") {
		if part == "" {
			return false
		}
		for _, r := range part {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' {
				return false
			}
		}
	}
	return true
}

// setupReason is the park reason for a failed jsresource.EnsureConsumer.
func setupReason(err error) string {
	switch {
	case errors.Is(err, jsresource.ErrPermission):
		return reasonDurableDenied
	case errors.Is(err, jsresource.ErrIncompatible),
		errors.Is(err, jsresource.ErrNotCaptured),
		errors.Is(err, jsresource.ErrInvalid):
		return reasonDurableIncompatible
	case errors.Is(err, jetstream.ErrStreamNotFound):
		return reasonStreamNotFound
	default:
		return reasonDurableUnavailable
	}
}
