// Copyright 2026 The NATS Authors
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

// Package hooks gives the jetstream package access to unexported behavior
// of the nats package without adding public API.
package hooks

// OrderedIncomplete returns a nats.SubOpt for an ordered consumer that calls
// fn, and then unsubscribes, when an idle heartbeat shows that the server
// has nothing left to deliver although the last message received still had
// messages pending. Set by the nats package.
var OrderedIncomplete func(fn func()) any
