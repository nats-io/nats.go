// Copyright 2012-2026 The NATS Authors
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

package nats

// //////////////////////////////////////////////////////////////////////////////
// Package scoped specific tests here..
// //////////////////////////////////////////////////////////////////////////////

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nkeys"
)

func TestVersion(t *testing.T) {
	// Semantic versioning
	verRe := regexp.MustCompile(`\d+.\d+.\d+(-\S+)?`)
	if !verRe.MatchString(Version) {
		t.Fatalf("Version not compatible with semantic versioning: %q", Version)
	}
}

// Dumb wait program to sync on callbacks, etc... Will timeout
func Wait(ch chan bool) error {
	return WaitTime(ch, 5*time.Second)
}

func WaitTime(ch chan bool, timeout time.Duration) error {
	select {
	case <-ch:
		return nil
	case <-time.After(timeout):
	}
	return errors.New("timeout")
}

func stackFatalf(t *testing.T, f string, args ...any) {
	lines := make([]string, 0, 32)
	msg := fmt.Sprintf(f, args...)
	lines = append(lines, msg)

	// Generate the Stack of callers: Skip us and verify* frames.
	for i := 1; true; i++ {
		_, file, line, ok := runtime.Caller(i)
		if !ok {
			break
		}
		msg := fmt.Sprintf("%d - %s:%d", i, file, line)
		lines = append(lines, msg)
	}
	t.Fatalf("%s", strings.Join(lines, "\n"))
}

// Check the error channel for an error and if one is present,
// calls t.Fatal(e.Error()). Note that this supports tests that
// send nil to the error channel and so report error only if
// e is != nil.
func checkErrChannel(t *testing.T, errCh chan error) {
	t.Helper()
	select {
	case e := <-errCh:
		if e != nil {
			t.Fatal(e.Error())
		}
	default:
	}
}

func TestVersionMatchesTag(t *testing.T) {
	refType := os.Getenv("GITHUB_REF_TYPE")
	if refType != "tag" {
		t.SkipNow()
	}
	tag := os.Getenv("GITHUB_REF_NAME")
	// We expect a tag of the form vX.Y.Z. If that's not the case,
	// we need someone to have a look. So fail if first letter is not
	// a `v`
	if tag[0] != 'v' {
		t.Fatalf("Expect tag to start with `v`, tag is: %s", tag)
	}
	// Strip the `v` from the tag for the version comparison.
	if Version != tag[1:] {
		t.Fatalf("Version (%s) does not match tag (%s)", Version, tag[1:])
	}
}

func TestExpandPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		origUserProfile := os.Getenv("USERPROFILE")
		origHomeDrive, origHomePath := os.Getenv("HOMEDRIVE"), os.Getenv("HOMEPATH")
		defer func() {
			os.Setenv("USERPROFILE", origUserProfile)
			os.Setenv("HOMEDRIVE", origHomeDrive)
			os.Setenv("HOMEPATH", origHomePath)
		}()

		cases := []struct {
			path        string
			userProfile string
			homeDrive   string
			homePath    string

			wantPath string
			wantErr  bool
		}{
			// Missing HOMEDRIVE and HOMEPATH.
			{path: "/Foo/Bar", userProfile: `C:\Foo\Bar`, wantPath: "/Foo/Bar"},
			{path: "Foo/Bar", userProfile: `C:\Foo\Bar`, wantPath: "Foo/Bar"},
			{path: "~/Fizz", userProfile: `C:\Foo\Bar`, wantPath: `C:\Foo\Bar\Fizz`},

			// Missing USERPROFILE.
			{path: "~/Fizz", homeDrive: "X:", homePath: `\Foo\Bar`, wantPath: `X:\Foo\Bar\Fizz`},

			// Set all environment variables. HOMEDRIVE and HOMEPATH take
			// precedence.
			{path: "~/Fizz", userProfile: `C:\Foo\Bar`,
				homeDrive: "X:", homePath: `\Foo\Bar`, wantPath: `X:\Foo\Bar\Fizz`},

			// Missing all environment variables.
			{path: "~/Fizz", wantErr: true},
		}
		for i, c := range cases {
			t.Run(fmt.Sprintf("windows case %d", i), func(t *testing.T) {
				os.Setenv("USERPROFILE", c.userProfile)
				os.Setenv("HOMEDRIVE", c.homeDrive)
				os.Setenv("HOMEPATH", c.homePath)

				gotPath, err := expandPath(c.path)
				if !c.wantErr && err != nil {
					t.Fatalf("unexpected error: got=%v; want=%v", err, nil)
				} else if c.wantErr && err == nil {
					t.Fatalf("unexpected success: got=%v; want=%v", nil, "err")
				}

				if gotPath != c.wantPath {
					t.Fatalf("unexpected path: got=%v; want=%v", gotPath, c.wantPath)
				}
			})
		}

		return
	}

	// Unix tests

	origHome := os.Getenv("HOME")
	defer os.Setenv("HOME", origHome)

	cases := []struct {
		path    string
		home    string
		testEnv string

		wantPath string
		wantErr  bool
	}{
		{path: "/foo/bar", home: "/fizz/buzz", wantPath: "/foo/bar"},
		{path: "foo/bar", home: "/fizz/buzz", wantPath: "foo/bar"},
		{path: "~/fizz", home: "/foo/bar", wantPath: "/foo/bar/fizz"},
		{path: "$HOME/fizz", home: "/foo/bar", wantPath: "/foo/bar/fizz"},

		// missing HOME env var
		{path: "~/fizz", wantErr: true},
	}
	for i, c := range cases {
		t.Run(fmt.Sprintf("unix case %d", i), func(t *testing.T) {
			os.Setenv("HOME", c.home)

			gotPath, err := expandPath(c.path)
			if !c.wantErr && err != nil {
				t.Fatalf("unexpected error: got=%v; want=%v", err, nil)
			} else if c.wantErr && err == nil {
				t.Fatalf("unexpected success: got=%v; want=%v", nil, "err")
			}

			if gotPath != c.wantPath {
				t.Fatalf("unexpected path: got=%v; want=%v", gotPath, c.wantPath)
			}
		})
	}
}

// //////////////////////////////////////////////////////////////////////////////
// ServerPool tests
// //////////////////////////////////////////////////////////////////////////////

var testServers = []string{
	"nats://localhost:1222",
	"nats://localhost:1223",
	"nats://localhost:1224",
	"nats://localhost:1225",
	"nats://localhost:1226",
	"nats://localhost:1227",
	"nats://localhost:1228",
}

func TestSimplifiedURLs(t *testing.T) {
	for _, test := range []struct {
		name     string
		servers  []string
		expected []string
	}{
		{
			"nats",
			[]string{
				"nats://host1:1234/",
				"nats://host1:1234",
				"nats://host2:",
				"nats://host3",
				"host4:1234",
				"host5:",
				"host6",
				"nats://[::1:2:3:4]:1234",
				"nats://[::5:6:7:8]:",
				"nats://[::9:10:11:12]",
				"[::13:14:15:16]:",
				"[::17:18:19:20]:1234",
				"nats://host7/",
				"host8/",
				"nats://[::21:22:23:24]/",
			},
			[]string{
				"nats://host1:1234/",
				"nats://host1:1234",
				"nats://host2:4222",
				"nats://host3:4222",
				"nats://host4:1234",
				"nats://host5:4222",
				"nats://host6:4222",
				"nats://[::1:2:3:4]:1234",
				"nats://[::5:6:7:8]:4222",
				"nats://[::9:10:11:12]:4222",
				"nats://[::13:14:15:16]:4222",
				"nats://[::17:18:19:20]:1234",
				"nats://host7:4222/",
				"nats://host8:4222/",
				"nats://[::21:22:23:24]:4222/",
			},
		},
		{
			"ws",
			[]string{
				"ws://host1:1234",
				"ws://host2:",
				"ws://host3",
				"ws://[::1:2:3:4]:1234",
				"ws://[::5:6:7:8]:",
				"ws://[::9:10:11:12]",
				"ws://host4/nats",
				"ws://host5:/nats?x=1",
			},
			[]string{
				"ws://host1:1234",
				"ws://host2:80",
				"ws://host3:80",
				"ws://[::1:2:3:4]:1234",
				"ws://[::5:6:7:8]:80",
				"ws://[::9:10:11:12]:80",
				"ws://host4:80/nats",
				"ws://host5:80/nats?x=1",
			},
		},
		{
			"wss",
			[]string{
				"wss://host1:1234",
				"wss://host2:",
				"wss://host3",
				"wss://[::1:2:3:4]:1234",
				"wss://[::5:6:7:8]:",
				"wss://[::9:10:11:12]",
				"wss://host4/nats",
			},
			[]string{
				"wss://host1:1234",
				"wss://host2:443",
				"wss://host3:443",
				"wss://[::1:2:3:4]:1234",
				"wss://[::5:6:7:8]:443",
				"wss://[::9:10:11:12]:443",
				"wss://host4:443/nats",
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			opts := GetDefaultOptions()
			opts.NoRandomize = true
			opts.Servers = test.servers

			nc := &Conn{Opts: opts}
			if err := nc.setupServerPool(); err != nil {
				t.Fatalf("Problem setting up Server Pool: %v\n", err)
			}
			// Check server pool directly
			for i, u := range nc.srvPool {
				if u.URL.String() != test.expected[i] {
					t.Fatalf("Expected url %q, got %q", test.expected[i], u.URL.String())
				}
			}
		})
	}
}

func TestServersRandomize(t *testing.T) {
	opts := GetDefaultOptions()
	opts.Servers = testServers
	nc := &Conn{Opts: opts}
	if err := nc.setupServerPool(); err != nil {
		t.Fatalf("Problem setting up Server Pool: %v\n", err)
	}
	// Build []string from srvPool
	clientServers := []string{}
	for _, s := range nc.srvPool {
		clientServers = append(clientServers, s.URL.String())
	}
	// In theory this could happen..
	if reflect.DeepEqual(testServers, clientServers) {
		t.Fatalf("ServerPool list not randomized\n")
	}

	// Now test that we do not randomize if proper flag is set.
	opts = GetDefaultOptions()
	opts.Servers = testServers
	opts.NoRandomize = true
	nc = &Conn{Opts: opts}
	if err := nc.setupServerPool(); err != nil {
		t.Fatalf("Problem setting up Server Pool: %v\n", err)
	}
	// Build []string from srvPool
	clientServers = []string{}
	for _, s := range nc.srvPool {
		clientServers = append(clientServers, s.URL.String())
	}
	if !reflect.DeepEqual(testServers, clientServers) {
		t.Fatalf("ServerPool list should not be randomized\n")
	}

	// Although the original intent was that if Opts.Url is
	// set, Opts.Servers is not (and vice versa), the behavior
	// is that Opts.Url is always first, even when randomization
	// is enabled. So make sure that this is still the case.
	opts = GetDefaultOptions()
	opts.Url = DefaultURL
	opts.Servers = testServers
	nc = &Conn{Opts: opts}
	if err := nc.setupServerPool(); err != nil {
		t.Fatalf("Problem setting up Server Pool: %v\n", err)
	}
	// Build []string from srvPool
	clientServers = []string{}
	for _, s := range nc.srvPool {
		clientServers = append(clientServers, s.URL.String())
	}
	// In theory this could happen..
	if reflect.DeepEqual(testServers, clientServers) {
		t.Fatalf("ServerPool list not randomized\n")
	}
	if clientServers[0] != DefaultURL {
		t.Fatalf("Options.Url should be first in the array, got %v", clientServers[0])
	}
}

func TestSelectNextServer(t *testing.T) {
	opts := GetDefaultOptions()
	opts.Servers = testServers
	opts.NoRandomize = true
	nc := &Conn{Opts: opts}
	if err := nc.setupServerPool(); err != nil {
		t.Fatalf("Problem setting up Server Pool: %v\n", err)
	}
	if nc.current != nc.srvPool[0] {
		t.Fatalf("Wrong default selection: %v\n", nc.current.URL)
	}

	sel, err := nc.selectNextServer()
	if err != nil {
		t.Fatalf("Got an err: %v\n", err)
	}
	// Check that we are now looking at #2, and current is now last.
	if len(nc.srvPool) != len(testServers) {
		t.Fatalf("List is incorrect size: %d vs %d\n", len(nc.srvPool), len(testServers))
	}
	if nc.current.URL.String() != testServers[1] {
		t.Fatalf("Selection incorrect: %v vs %v\n", nc.current.URL, testServers[1])
	}
	if nc.srvPool[len(nc.srvPool)-1].URL.String() != testServers[0] {
		t.Fatalf("Did not push old to last position\n")
	}
	if sel != nc.srvPool[0] {
		t.Fatalf("Did not return correct server: %v vs %v\n", sel.URL, nc.srvPool[0].URL)
	}

	// Test that we do not keep servers where we have tried to reconnect past our limit.
	nc.srvPool[0].Reconnects = int(opts.MaxReconnect)
	if _, err := nc.selectNextServer(); err != nil {
		t.Fatalf("Got an err: %v\n", err)
	}
	// Check that we are now looking at #3, and current is not in the list.
	if len(nc.srvPool) != len(testServers)-1 {
		t.Fatalf("List is incorrect size: %d vs %d\n", len(nc.srvPool), len(testServers)-1)
	}
	if nc.current.URL.String() != testServers[2] {
		t.Fatalf("Selection incorrect: %v vs %v\n", nc.current.URL, testServers[2])
	}
	if nc.srvPool[len(nc.srvPool)-1].URL.String() == testServers[1] {
		t.Fatalf("Did not throw away the last server correctly\n")
	}
}

// This will test that comma separated url strings work properly for
// the Connect() command.
func TestUrlArgument(t *testing.T) {
	check := func(url string, expected []string) {
		if !reflect.DeepEqual(processUrlString(url), expected) {
			t.Fatalf("Got wrong response processing URL: %q, RES: %#v\n", url, processUrlString(url))
		}
	}
	// This is normal case
	oneExpected := []string{"nats://localhost:1222"}

	check("nats://localhost:1222", oneExpected)
	check("nats://localhost:1222 ", oneExpected)
	check(" nats://localhost:1222", oneExpected)
	check(" nats://localhost:1222 ", oneExpected)

	var multiExpected = []string{
		"nats://localhost:1222",
		"nats://localhost:1223",
		"nats://localhost:1224",
	}

	check("nats://localhost:1222,nats://localhost:1223,nats://localhost:1224", multiExpected)
	check("nats://localhost:1222, nats://localhost:1223, nats://localhost:1224", multiExpected)
	check(" nats://localhost:1222, nats://localhost:1223, nats://localhost:1224 ", multiExpected)
	check("nats://localhost:1222,   nats://localhost:1223  ,nats://localhost:1224", multiExpected)
}

func TestParserPing(t *testing.T) {
	c := &Conn{}
	c.newReaderWriter()
	c.bw.switchToPending()

	c.ps = &parseState{}

	if c.ps.state != OP_START {
		t.Fatalf("Expected OP_START vs %d\n", c.ps.state)
	}
	ping := []byte("PING\r\n")
	err := c.parse(ping[:1])
	if err != nil || c.ps.state != OP_P {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(ping[1:2])
	if err != nil || c.ps.state != OP_PI {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(ping[2:3])
	if err != nil || c.ps.state != OP_PIN {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(ping[3:4])
	if err != nil || c.ps.state != OP_PING {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(ping[4:5])
	if err != nil || c.ps.state != OP_PING {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(ping[5:6])
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(ping)
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	// Should tolerate spaces
	ping = []byte("PING  \r")
	err = c.parse(ping)
	if err != nil || c.ps.state != OP_PING {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	c.ps.state = OP_START
	ping = []byte("PING  \r  \n")
	err = c.parse(ping)
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
}

func TestParserErr(t *testing.T) {
	c := &Conn{}
	c.status = CLOSED
	c.newReaderWriter()
	c.bw.switchToPending()

	c.ps = &parseState{}

	// This test focuses on the parser only, not how the error is
	// actually processed by the upper layer.

	if c.ps.state != OP_START {
		t.Fatalf("Expected OP_START vs %d\n", c.ps.state)
	}

	expectedError := "'Any kind of error'"
	errProto := []byte("-ERR  " + expectedError + "\r\n")
	err := c.parse(errProto[:1])
	if err != nil || c.ps.state != OP_MINUS {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[1:2])
	if err != nil || c.ps.state != OP_MINUS_E {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[2:3])
	if err != nil || c.ps.state != OP_MINUS_ER {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[3:4])
	if err != nil || c.ps.state != OP_MINUS_ERR {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[4:5])
	if err != nil || c.ps.state != OP_MINUS_ERR_SPC {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[5:6])
	if err != nil || c.ps.state != OP_MINUS_ERR_SPC {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}

	// Check with split arg buffer
	err = c.parse(errProto[6:7])
	if err != nil || c.ps.state != MINUS_ERR_ARG {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[7:10])
	if err != nil || c.ps.state != MINUS_ERR_ARG {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[10 : len(errProto)-2])
	if err != nil || c.ps.state != MINUS_ERR_ARG {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	if c.ps.argBuf == nil {
		t.Fatal("ArgBuf should not be nil")
	}
	s := string(c.ps.argBuf)
	if s != expectedError {
		t.Fatalf("Expected %v, got %v", expectedError, s)
	}
	err = c.parse(errProto[len(errProto)-2:])
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}

	// Check without split arg buffer
	errProto = []byte("-ERR 'Any error'\r\n")
	err = c.parse(errProto)
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
}

func TestParserOK(t *testing.T) {
	c := &Conn{}
	c.ps = &parseState{}

	if c.ps.state != OP_START {
		t.Fatalf("Expected OP_START vs %d\n", c.ps.state)
	}
	errProto := []byte("+OKay\r\n")
	err := c.parse(errProto[:1])
	if err != nil || c.ps.state != OP_PLUS {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[1:2])
	if err != nil || c.ps.state != OP_PLUS_O {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[2:3])
	if err != nil || c.ps.state != OP_PLUS_OK {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(errProto[3:])
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
}

func TestParserShouldFail(t *testing.T) {
	c := &Conn{}
	c.ps = &parseState{}

	if err := c.parse([]byte(" PING")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("POO")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("Px")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("PIx")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("PINx")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	// Stop here because 'PING' protos are tolerant for anything between PING and \n

	c.ps.state = OP_START
	if err := c.parse([]byte("POx")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("PONx")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	// Stop here because 'PONG' protos are tolerant for anything between PONG and \n

	c.ps.state = OP_START
	if err := c.parse([]byte("ZOO")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("Mx\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("MSx\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("MSGx\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("MSG  foo\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("MSG \r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("MSG foo 1\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("MSG foo bar 1\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("MSG foo bar 1 baz\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("MSG foo 1 bar baz\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("+x\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("+Ox\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("-x\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("-Ex\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("-ERx\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
	c.ps.state = OP_START
	if err := c.parse([]byte("-ERRx\r\n")); err == nil {
		t.Fatal("Should have received a parse error")
	}
}

func TestParserMsgSizeLimit(t *testing.T) {
	for _, proto := range []string{
		"MSG foo 1 9223372036854775807\r\n",
		"MSG foo 1 _INBOX.bar 9223372036854775807\r\n",
		"MSG foo 1 4611686018427387904\r\n",
		"HMSG foo 1 0 9223372036854775807\r\n",
		"HMSG foo 1 _INBOX.bar 0 9223372036854775807\r\n",
		"HMSG foo 1 4611686018427387904 4611686018427387904\r\n",
	} {
		nc := &Conn{ps: &parseState{}}
		if err := nc.parse([]byte(proto)); err == nil {
			t.Errorf("Expected a parse error for %q", proto)
		}
	}

	// The server never sends sizes longer than 9 digits.
	for _, tc := range []struct {
		hdr  int
		args string
		ok   bool
	}{
		{-1, "foo 1 999999999", true},
		{-1, "foo 1 1000000000", false},
		{0, "foo 1 999999999 999999999", true},
		{0, "foo 1 1000000000 1000000000", false},
	} {
		nc := &Conn{ps: &parseState{hdr: tc.hdr}}
		err := nc.processMsgArgs([]byte(tc.args))
		if tc.ok && (err != nil || nc.ps.ma.size != 999999999) {
			t.Errorf("Expected %q to be accepted, got size %d, err %v", tc.args, nc.ps.ma.size, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("Expected %q to be rejected", tc.args)
		}
	}
}

func TestParserSplitMsg(t *testing.T) {
	nc := &Conn{}
	nc.ps = &parseState{}

	buf := []byte("MSG a\r\n")
	err := nc.parse(buf)
	if err == nil {
		t.Fatal("Expected an error")
	}
	nc.ps = &parseState{}

	buf = []byte("MSG a b c\r\n")
	err = nc.parse(buf)
	if err == nil {
		t.Fatal("Expected an error")
	}
	nc.ps = &parseState{}

	expectedCount := uint64(1)
	expectedSize := uint64(3)

	buf = []byte("MSG a")
	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}
	if nc.ps.argBuf == nil {
		t.Fatal("Arg buffer should have been created")
	}

	buf = []byte(" 1 3\r\nf")
	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}
	if nc.ps.ma.size != 3 {
		t.Fatalf("Wrong msg size: %d instead of 3", nc.ps.ma.size)
	}
	if nc.ps.ma.sid != 1 {
		t.Fatalf("Wrong sid: %d instead of 1", nc.ps.ma.sid)
	}
	if string(nc.ps.ma.subject) != "a" {
		t.Fatalf("Wrong subject: '%s' instead of 'a'", string(nc.ps.ma.subject))
	}
	if nc.ps.msgBuf == nil {
		t.Fatal("Msg buffer should have been created")
	}

	buf = []byte("oo\r\n")
	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}
	if (nc.Statistics.InMsgs != expectedCount) || (nc.Statistics.InBytes != expectedSize) {
		t.Fatalf("Wrong stats: %d - %d instead of %d - %d", nc.Statistics.InMsgs, nc.Statistics.InBytes, expectedCount, expectedSize)
	}
	if (nc.ps.argBuf != nil) || (nc.ps.msgBuf != nil) {
		t.Fatal("Buffers should be nil now")
	}

	buf = []byte("MSG a 1 3\r\nfo")
	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}
	if nc.ps.ma.size != 3 {
		t.Fatalf("Wrong msg size: %d instead of 3", nc.ps.ma.size)
	}
	if nc.ps.ma.sid != 1 {
		t.Fatalf("Wrong sid: %d instead of 1", nc.ps.ma.sid)
	}
	if string(nc.ps.ma.subject) != "a" {
		t.Fatalf("Wrong subject: '%s' instead of 'a'", string(nc.ps.ma.subject))
	}
	if nc.ps.argBuf == nil {
		t.Fatal("Arg buffer should have been created")
	}
	if nc.ps.msgBuf == nil {
		t.Fatal("Msg buffer should have been created")
	}

	expectedCount++
	expectedSize += 3

	buf = []byte("o\r\n")
	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}
	if (nc.Statistics.InMsgs != expectedCount) || (nc.Statistics.InBytes != expectedSize) {
		t.Fatalf("Wrong stats: %d - %d instead of %d - %d", nc.Statistics.InMsgs, nc.Statistics.InBytes, expectedCount, expectedSize)
	}
	if (nc.ps.argBuf != nil) || (nc.ps.msgBuf != nil) {
		t.Fatal("Buffers should be nil now")
	}

	buf = []byte("MSG a 1 6\r\nfo")
	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}
	if nc.ps.ma.size != 6 {
		t.Fatalf("Wrong msg size: %d instead of 3", nc.ps.ma.size)
	}
	if nc.ps.ma.sid != 1 {
		t.Fatalf("Wrong sid: %d instead of 1", nc.ps.ma.sid)
	}
	if string(nc.ps.ma.subject) != "a" {
		t.Fatalf("Wrong subject: '%s' instead of 'a'", string(nc.ps.ma.subject))
	}
	if nc.ps.argBuf == nil {
		t.Fatal("Arg buffer should have been created")
	}
	if nc.ps.msgBuf == nil {
		t.Fatal("Msg buffer should have been created")
	}

	buf = []byte("ob")
	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}

	expectedCount++
	expectedSize += 6

	buf = []byte("ar\r\n")
	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}
	if (nc.Statistics.InMsgs != expectedCount) || (nc.Statistics.InBytes != expectedSize) {
		t.Fatalf("Wrong stats: %d - %d instead of %d - %d", nc.Statistics.InMsgs, nc.Statistics.InBytes, expectedCount, expectedSize)
	}
	if (nc.ps.argBuf != nil) || (nc.ps.msgBuf != nil) {
		t.Fatal("Buffers should be nil now")
	}

	// Let's have a msg that is bigger than the parser's scratch size.
	// Since we prepopulate the msg with 'foo', adding 3 to the size.
	msgSize := cap(nc.ps.scratch) + 100 + 3
	buf = []byte(fmt.Sprintf("MSG a 1 b %d\r\nfoo", msgSize))
	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}
	if nc.ps.ma.size != msgSize {
		t.Fatalf("Wrong msg size: %d instead of %d", nc.ps.ma.size, msgSize)
	}
	if nc.ps.ma.sid != 1 {
		t.Fatalf("Wrong sid: %d instead of 1", nc.ps.ma.sid)
	}
	if string(nc.ps.ma.subject) != "a" {
		t.Fatalf("Wrong subject: '%s' instead of 'a'", string(nc.ps.ma.subject))
	}
	if string(nc.ps.ma.reply) != "b" {
		t.Fatalf("Wrong reply: '%s' instead of 'b'", string(nc.ps.ma.reply))
	}
	if nc.ps.argBuf == nil {
		t.Fatal("Arg buffer should have been created")
	}
	if nc.ps.msgBuf == nil {
		t.Fatal("Msg buffer should have been created")
	}

	expectedCount++
	expectedSize += uint64(msgSize)

	bufSize := msgSize - 3

	buf = make([]byte, bufSize)
	for i := 0; i < bufSize; i++ {
		buf[i] = byte('a' + (i % 26))
	}

	err = nc.parse(buf)
	if err != nil {
		t.Fatalf("Parser error: %v", err)
	}
	if nc.ps.state != MSG_PAYLOAD {
		t.Fatalf("Wrong state: %v instead of %v", nc.ps.state, MSG_PAYLOAD)
	}
	if nc.ps.ma.size != msgSize {
		t.Fatalf("Wrong (ma) msg size: %d instead of %d", nc.ps.ma.size, msgSize)
	}
	if len(nc.ps.msgBuf) != msgSize {
		t.Fatalf("Wrong msg size: %d instead of %d", len(nc.ps.msgBuf), msgSize)
	}
	// Check content:
	if string(nc.ps.msgBuf[0:3]) != "foo" {
		t.Fatalf("Wrong msg content: %s", string(nc.ps.msgBuf))
	}
	for k := 3; k < nc.ps.ma.size; k++ {
		if nc.ps.msgBuf[k] != byte('a'+((k-3)%26)) {
			t.Fatalf("Wrong msg content: %s", string(nc.ps.msgBuf))
		}
	}

	buf = []byte("\r\n")
	if err := nc.parse(buf); err != nil {
		t.Fatalf("Unexpected error during parsing: %v", err)
	}
	if (nc.Statistics.InMsgs != expectedCount) || (nc.Statistics.InBytes != expectedSize) {
		t.Fatalf("Wrong stats: %d - %d instead of %d - %d", nc.Statistics.InMsgs, nc.Statistics.InBytes, expectedCount, expectedSize)
	}
	if (nc.ps.argBuf != nil) || (nc.ps.msgBuf != nil) {
		t.Fatal("Buffers should be nil now")
	}
	if nc.ps.state != OP_START {
		t.Fatalf("Wrong state: %v", nc.ps.state)
	}
}

func TestNormalizeError(t *testing.T) {
	expected := "Typical Error"
	if s := normalizeErr("-ERR '" + expected + "'"); s != expected {
		t.Fatalf("Expected '%s', got '%s'", expected, s)
	}

	expected = "Trim Surrounding Spaces"
	if s := normalizeErr("-ERR    '" + expected + "'   "); s != expected {
		t.Fatalf("Expected '%s', got '%s'", expected, s)
	}

	expected = "Trim Surrounding Spaces Without Quotes"
	if s := normalizeErr("-ERR    " + expected + "   "); s != expected {
		t.Fatalf("Expected '%s', got '%s'", expected, s)
	}

	expected = "Error Without Quotes"
	if s := normalizeErr("-ERR " + expected); s != expected {
		t.Fatalf("Expected '%s', got '%s'", expected, s)
	}

	expected = "Error With Quote Only On Left"
	if s := normalizeErr("-ERR '" + expected); s != expected {
		t.Fatalf("Expected '%s', got '%s'", expected, s)
	}

	expected = "Error With Quote Only On Right"
	if s := normalizeErr("-ERR " + expected + "'"); s != expected {
		t.Fatalf("Expected '%s', got '%s'", expected, s)
	}
}

func TestAsyncINFO(t *testing.T) {
	opts := GetDefaultOptions()
	c := &Conn{Opts: opts}

	c.ps = &parseState{}

	if c.ps.state != OP_START {
		t.Fatalf("Expected OP_START vs %d\n", c.ps.state)
	}

	info := []byte("INFO {}\r\n")
	if c.ps.state != OP_START {
		t.Fatalf("Expected OP_START vs %d\n", c.ps.state)
	}
	err := c.parse(info[:1])
	if err != nil || c.ps.state != OP_I {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(info[1:2])
	if err != nil || c.ps.state != OP_IN {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(info[2:3])
	if err != nil || c.ps.state != OP_INF {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(info[3:4])
	if err != nil || c.ps.state != OP_INFO {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(info[4:5])
	if err != nil || c.ps.state != OP_INFO_SPC {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	err = c.parse(info[5:])
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}

	// All at once
	err = c.parse(info)
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}

	// Server pool needs to be setup
	c.setupServerPool()

	// Partials requiring argBuf
	expectedServer := ServerInfo{
		ID:           "test",
		Host:         "localhost",
		Port:         4222,
		AuthRequired: true,
		TLSRequired:  true,
		MaxPayload:   2 * 1024 * 1024,
		ConnectURLs:  []string{"localhost:5222", "localhost:6222"},
	}
	// Set NoRandomize so that the check with expectedServer info
	// matches.
	c.Opts.NoRandomize = true

	b, _ := json.Marshal(expectedServer)
	info = []byte(fmt.Sprintf("INFO %s\r\n", b))
	if c.ps.state != OP_START {
		t.Fatalf("Expected OP_START vs %d\n", c.ps.state)
	}
	err = c.parse(info[:9])
	if err != nil || c.ps.state != INFO_ARG || c.ps.argBuf == nil {
		t.Fatalf("Unexpected: %d err: %v argBuf: %v\n", c.ps.state, err, c.ps.argBuf)
	}
	err = c.parse(info[9:11])
	if err != nil || c.ps.state != INFO_ARG || c.ps.argBuf == nil {
		t.Fatalf("Unexpected: %d err: %v argBuf: %v\n", c.ps.state, err, c.ps.argBuf)
	}
	err = c.parse(info[11:])
	if err != nil || c.ps.state != OP_START || c.ps.argBuf != nil {
		t.Fatalf("Unexpected: %d err: %v argBuf: %v\n", c.ps.state, err, c.ps.argBuf)
	}
	if !reflect.DeepEqual(c.info, expectedServer) {
		t.Fatalf("Expected server info to be: %v, got: %v", expectedServer, c.info)
	}

	// Good INFOs
	good := []string{"INFO {}\r\n", "INFO  {}\r\n", "INFO {} \r\n", "INFO { \"server_id\": \"test\"  }   \r\n", "INFO {\"connect_urls\":[]}\r\n"}
	for _, gi := range good {
		c.ps = &parseState{}
		err = c.parse([]byte(gi))
		if err != nil || c.ps.state != OP_START {
			t.Fatalf("Protocol %q should be fine. Err=%v state=%v", gi, err, c.ps.state)
		}
	}

	// Wrong INFOs
	wrong := []string{"IxNFO {}\r\n", "INxFO {}\r\n", "INFxO {}\r\n", "INFOx {}\r\n", "INFO{}\r\n", "INFO {}"}
	for _, wi := range wrong {
		c.ps = &parseState{}
		err = c.parse([]byte(wi))
		if err == nil && c.ps.state == OP_START {
			t.Fatalf("Protocol %q should have failed", wi)
		}
	}

	checkPool := func(urls ...string) {
		// Check both pool and urls map
		if len(c.srvPool) != len(urls) {
			stackFatalf(t, "Pool should have %d elements, has %d", len(urls), len(c.srvPool))
		}
		if len(c.urls) != len(urls) {
			stackFatalf(t, "Map should have %d elements, has %d", len(urls), len(c.urls))
		}
		for _, url := range urls {
			if _, present := c.urls[url]; !present {
				stackFatalf(t, "Pool should have %q", url)
			}
		}
	}

	// Now test the decoding of "connect_urls"

	// Reset the pool
	c.setupServerPool()
	// Reinitialize the parser
	c.ps = &parseState{}

	info = []byte("INFO {\"connect_urls\":[\"localhost:4222\", \"localhost:5222\"]}\r\n")
	err = c.parse(info)
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	// Pool now should contain 127.0.0.1:4222 (the default URL), localhost:4222 and localhost:5222
	checkPool("127.0.0.1:4222", "localhost:4222", "localhost:5222")

	// Make sure that if client receives the same, it is not added again.
	err = c.parse(info)
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	// Pool should still contain 127.0.0.1:4222 (the default URL), localhost:4222 and localhost:5222
	checkPool("127.0.0.1:4222", "localhost:4222", "localhost:5222")

	// Receive a new URL
	info = []byte("INFO {\"connect_urls\":[\"localhost:4222\", \"localhost:5222\", \"localhost:6222\"]}\r\n")
	err = c.parse(info)
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	// Pool now should contain 127.0.0.1:4222 (the default URL), localhost:4222, localhost:5222 and localhost:6222
	checkPool("127.0.0.1:4222", "localhost:4222", "localhost:5222", "localhost:6222")

	// Check that pool may be randomized on setup, but new URLs are always
	// added at end of pool.
	c.Opts.NoRandomize = false
	c.Opts.Servers = testServers
	// Reset the pool
	c.setupServerPool()
	// Reinitialize the parser
	c.ps = &parseState{}
	// Capture the pool sequence after randomization
	urlsAfterPoolSetup := make([]string, 0, len(c.srvPool))
	for _, srv := range c.srvPool {
		urlsAfterPoolSetup = append(urlsAfterPoolSetup, srv.URL.Host)
	}
	checkNewURLsAddedRandomly := func() {
		t.Helper()
		var ok bool
		for i := 0; i < len(urlsAfterPoolSetup); i++ {
			if c.srvPool[i].URL.Host != urlsAfterPoolSetup[i] {
				ok = true
				break
			}
		}
		if !ok {
			t.Fatalf("New URLs were not added randmonly: %q", c.Servers())
		}
	}
	// Add new urls
	newURLs := "\"impA:4222\", \"impB:4222\", \"impC:4222\", " +
		"\"impD:4222\", \"impE:4222\", \"impF:4222\", \"impG:4222\", " +
		"\"impH:4222\", \"impI:4222\", \"impJ:4222\""
	info = []byte("INFO {\"connect_urls\":[" + newURLs + "]}\r\n")
	err = c.parse(info)
	if err != nil || c.ps.state != OP_START {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	checkNewURLsAddedRandomly()
	// Check that we have not moved the first URL
	if u := c.srvPool[0].URL.Host; u != urlsAfterPoolSetup[0] {
		t.Fatalf("Expected first URL to be %q, got %q", urlsAfterPoolSetup[0], u)
	}
}

func TestConnServers(t *testing.T) {
	opts := GetDefaultOptions()
	c := &Conn{Opts: opts}
	c.ps = &parseState{}
	c.setupServerPool()

	validateURLs := func(serverUrls []string, expectedUrls ...string) {
		var found bool
		if len(serverUrls) != len(expectedUrls) {
			stackFatalf(t, "Array should have %d elements, has %d", len(expectedUrls), len(serverUrls))
		}

		for _, ev := range expectedUrls {
			found = false
			for _, av := range serverUrls {
				if ev == av {
					found = true
					break
				}
			}
			if !found {
				stackFatalf(t, "array is missing %q in %v", ev, serverUrls)
			}
		}
	}

	// check the default url
	validateURLs(c.Servers(), "nats://127.0.0.1:4222")
	if len(c.DiscoveredServers()) != 0 {
		t.Fatalf("Expected no discovered servers")
	}

	// Add a new URL
	err := c.parse([]byte("INFO {\"connect_urls\":[\"localhost:5222\"]}\r\n"))
	if err != nil {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}
	// Server list should now contain both the default and the new url.
	validateURLs(c.Servers(), "nats://127.0.0.1:4222", "nats://localhost:5222")
	// Discovered servers should only contain the new url.
	validateURLs(c.DiscoveredServers(), "nats://localhost:5222")

	// verify user credentials are stripped out.
	opts.Servers = []string{"nats://user:pass@localhost:4333", "nats://token@localhost:4444"}
	c = &Conn{Opts: opts}
	c.ps = &parseState{}
	c.setupServerPool()

	validateURLs(c.Servers(), "nats://localhost:4333", "nats://localhost:4444")
}

func TestIgnoreDiscoveredServers(t *testing.T) {
	opts := GetDefaultOptions()
	opts.IgnoreDiscoveredServers = true
	c := &Conn{Opts: opts}
	c.ps = &parseState{}
	c.setupServerPool()

	if len(c.Servers()) != 1 {
		t.Fatalf("Expected 1 server, got %d", len(c.Servers()))
	}

	err := c.parse([]byte("INFO {\"connect_urls\":[\"localhost:5222\", \"localhost:6222\"]}\r\n"))
	if err != nil {
		t.Fatalf("Unexpected: %d : %v\n", c.ps.state, err)
	}

	if len(c.Servers()) != 1 {
		t.Fatalf("Expected 1 server, got %d: %v", len(c.Servers()), c.Servers())
	}
	if len(c.DiscoveredServers()) != 0 {
		t.Fatalf("Expected no discovered servers, got %v", c.DiscoveredServers())
	}
}

func TestNoEchoOldServer(t *testing.T) {
	opts := GetDefaultOptions()
	opts.Url = DefaultURL
	opts.NoEcho = true

	nc := &Conn{Opts: opts}
	if err := nc.setupServerPool(); err != nil {
		t.Fatalf("Problem setting up Server Pool: %v\n", err)
	}

	// Old style with no proto, meaning 0. We need Proto:1 for NoEcho support.
	oldInfo := "{\"server_id\":\"22\",\"version\":\"1.1.0\",\"go\":\"go1.10.2\",\"port\":4222,\"max_payload\":1048576}"

	err := nc.processInfo(oldInfo)
	if err != nil {
		t.Fatalf("Error processing old style INFO: %v\n", err)
	}

	// Make sure connectProto generates an error.
	_, err = nc.connectProto()
	if err == nil {
		t.Fatalf("Expected an error but got none\n")
	}
}

func TestExpiredAuthentication(t *testing.T) {
	// The goal of these tests was to check how a client with an expiring JWT
	// behaves. It should receive an async -ERR indicating that the auth
	// has expired, which will trigger reconnects. There, the lib should
	// received -ERR for auth violation in response to the CONNECT (instead
	// of the PONG). The library should close the connection after receiving
	// twice the same auth error.
	// If we use an actual JWT that expires, the way the JWT library expires
	// a JWT cause the server to send the async -ERR first but then accepts
	// the CONNECT (since JWT lib does not say that it has expired), but
	// when the server sets up the expire callback, that callback fires right
	// away and so client receives async -ERR again.
	// So for a deterministic test, we won't use an actual NATS Server.
	// Instead, we will use a mock that simply returns appropriate -ERR and
	// ensure the client behaves as expected.
	for _, test := range []struct {
		name          string
		expectedProto string
		expectedErr   error
		ignoreAbort   bool
	}{
		{"expired users credentials", AUTHENTICATION_EXPIRED_ERR, ErrAuthExpired, false},
		{"revoked users credentials", AUTHENTICATION_REVOKED_ERR, ErrAuthRevoked, false},
		{"expired account", ACCOUNT_AUTHENTICATION_EXPIRED_ERR, ErrAccountAuthExpired, false},
		{"expired users credentials", AUTHENTICATION_EXPIRED_ERR, ErrAuthExpired, true},
		{"revoked users credentials", AUTHENTICATION_REVOKED_ERR, ErrAuthRevoked, true},
		{"expired account", ACCOUNT_AUTHENTICATION_EXPIRED_ERR, ErrAccountAuthExpired, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			l, e := net.Listen("tcp", "127.0.0.1:0")
			if e != nil {
				t.Fatal("Could not listen on an ephemeral port")
			}
			tl := l.(*net.TCPListener)
			defer tl.Close()

			addr := tl.Addr().(*net.TCPAddr)

			wg := sync.WaitGroup{}
			wg.Add(1)

			go func() {
				defer wg.Done()
				connect := 0
				for {
					conn, err := l.Accept()
					if err != nil {
						return
					}
					defer conn.Close()

					info := "INFO {\"server_id\":\"foobar\",\"nonce\":\"anonce\"}\r\n"
					conn.Write([]byte(info))

					// Read connect and ping commands sent from the client
					br := bufio.NewReaderSize(conn, 10*1024)
					br.ReadLine()
					br.ReadLine()

					if connect++; connect == 1 {
						conn.Write([]byte(fmt.Sprintf("%s%s", _PONG_OP_, _CRLF_)))
						time.Sleep(300 * time.Millisecond)
						conn.Write([]byte(fmt.Sprintf("-ERR '%s'\r\n", test.expectedProto)))
					} else {
						conn.Write([]byte(fmt.Sprintf("-ERR '%s'\r\n", AUTHORIZATION_ERR)))
					}
					conn.Close()
				}
			}()

			ch := make(chan bool)
			errCh := make(chan error, 10)

			url := fmt.Sprintf("nats://127.0.0.1:%d", addr.Port)
			opts := []Option{
				ReconnectWait(25 * time.Millisecond),
				ReconnectJitter(0, 0),
				MaxReconnects(-1),
				ErrorHandler(func(_ *Conn, _ *Subscription, e error) {
					select {
					case errCh <- e:
					default:
					}
				}),
				ClosedHandler(func(nc *Conn) {
					ch <- true
				}),
			}
			if test.ignoreAbort {
				opts = append(opts, IgnoreAuthErrorAbort())
			}
			nc, err := Connect(url, opts...)
			if err != nil {
				t.Fatalf("Expected to connect, got %v", err)
			}
			defer nc.Close()

			if test.ignoreAbort {
				// We expect more than 3 errors, as the connect attempt should not be aborted after 2 failed attempts.
				for i := 0; i < 4; i++ {
					select {
					case e := <-errCh:
						if i == 0 && e != test.expectedErr {
							t.Fatalf("Expected error %q, got %q", test.expectedErr, e)
						} else if i > 0 && e != ErrAuthorization {
							t.Fatalf("Expected error %q, got %q", ErrAuthorization, e)
						}
					case <-time.After(time.Second):
						if i == 0 {
							t.Fatalf("Missing %q error", test.expectedErr)
						} else {
							t.Fatalf("Missing %q error", ErrAuthorization)
						}
					}
				}
				return
			}
			// We should give up since we get the same error on both tries.
			if err := WaitTime(ch, 2*time.Second); err != nil {
				t.Fatal("Should have closed after multiple failed attempts.")
			}
			if stats := nc.Stats(); stats.Reconnects > 2 {
				t.Fatalf("Expected at most 2 reconnects, got %d", stats.Reconnects)
			}

			// We expect 3 errors, the expired auth/revoke error, then 2 AUTHORIZATION_ERR
			// before the connection is closed.
			for i := 0; i < 3; i++ {
				select {
				case e := <-errCh:
					if i == 0 && e != test.expectedErr {
						t.Fatalf("Expected error %q, got %q", test.expectedErr, e)
					} else if i > 0 && e != ErrAuthorization {
						t.Fatalf("Expected error %q, got %q", ErrAuthorization, e)
					}
				default:
					if i == 0 {
						t.Fatalf("Missing %q error", test.expectedErr)
					} else {
						t.Fatalf("Missing %q error", ErrAuthorization)
					}
				}
			}
			// We should not have any more error
			select {
			case e := <-errCh:
				t.Fatalf("Extra error: %v", e)
			default:
			}
			// Close the listener and wait for go routine to end.
			l.Close()
			wg.Wait()
		})
	}
}

func createTmpFile(t *testing.T, content []byte) string {
	t.Helper()
	conf, err := os.CreateTemp("", "")
	if err != nil {
		t.Fatalf("Error creating conf file: %v", err)
	}
	fName := conf.Name()
	conf.Close()
	if err := os.WriteFile(fName, content, 0666); err != nil {
		os.Remove(fName)
		t.Fatalf("Error writing conf file: %v", err)
	}
	return fName
}

func TestNKeyOptionFromSeed(t *testing.T) {
	if _, err := NkeyOptionFromSeed("file_that_does_not_exist"); err == nil {
		t.Fatal("Expected error got none")
	}

	seedFile := createTmpFile(t, []byte(`
		# No seed
		THIS_NOT_A_NKEY_SEED
	`))
	defer os.Remove(seedFile)
	if _, err := NkeyOptionFromSeed(seedFile); err == nil || !strings.Contains(err.Error(), "seed found") {
		t.Fatalf("Expected error about seed not found, got %v", err)
	}
	os.Remove(seedFile)

	seedFile = createTmpFile(t, []byte(`
		# Invalid seed
		SUBADSEED
	`))
	// Make sure that we detect SU (trim space) but it still fails because
	// this is not a valid NKey.
	if _, err := NkeyOptionFromSeed(seedFile); err == nil || strings.Contains(err.Error(), "seed found") {
		t.Fatalf("Expected error about invalid key, got %v", err)
	}
	os.Remove(seedFile)

	kp, _ := nkeys.CreateUser()
	seed, _ := kp.Seed()
	seedFile = createTmpFile(t, seed)
	opt, err := NkeyOptionFromSeed(seedFile)
	if err != nil {
		t.Fatalf("Error: %v", err)
	}

	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal("Could not listen on an ephemeral port")
	}
	tl := l.(*net.TCPListener)
	defer tl.Close()

	addr := tl.Addr().(*net.TCPAddr)

	ch := make(chan bool, 1)
	errCh := make(chan error, 1)
	rs := func(ch chan bool) {
		conn, err := l.Accept()
		if err != nil {
			errCh <- fmt.Errorf("error accepting client connection: %v", err)
			return
		}
		defer conn.Close()
		info := "INFO {\"server_id\":\"foobar\",\"nonce\":\"anonce\"}\r\n"
		conn.Write([]byte(info))

		// Read connect and ping commands sent from the client
		br := bufio.NewReaderSize(conn, 10*1024)
		line, _, err := br.ReadLine()
		if err != nil {
			errCh <- fmt.Errorf("expected CONNECT and PING from client, got: %s", err)
			return
		}
		// If client got an error reading the seed, it will not send it
		if bytes.Contains(line, []byte(`"sig":`)) {
			conn.Write([]byte("PONG\r\n"))
		} else {
			conn.Write([]byte(`-ERR go away\r\n`))
			conn.Close()
		}
		// Now wait to be notified that we can finish
		<-ch
		errCh <- nil
	}
	go rs(ch)

	nc, err := Connect(fmt.Sprintf("nats://127.0.0.1:%d", addr.Port), opt)
	if err != nil {
		t.Fatalf("Error on connect: %v", err)
	}
	nc.Close()
	close(ch)

	checkErrChannel(t, errCh)

	// Now that option is already created, change content of file
	os.WriteFile(seedFile, []byte(`xxxxx`), 0666)
	ch = make(chan bool, 1)
	go rs(ch)

	if _, err := Connect(fmt.Sprintf("nats://127.0.0.1:%d", addr.Port), opt); err == nil {
		t.Fatal("Expected error, got none")
	}
	close(ch)
	checkErrChannel(t, errCh)
}

func TestNoPanicOnSrvPoolSizeChanging(t *testing.T) {
	listeners := []net.Listener{}
	ports := []int{}

	for i := 0; i < 3; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Could not listen on an ephemeral port: %v", err)
		}
		defer l.Close()
		tl := l.(*net.TCPListener)
		ports = append(ports, tl.Addr().(*net.TCPAddr).Port)
		listeners = append(listeners, l)
	}

	wg := sync.WaitGroup{}
	wg.Add(len(listeners))

	connect := int32(0)
	srv := func(l net.Listener) {
		defer wg.Done()
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			defer conn.Close()

			var info string

			reject := atomic.AddInt32(&connect, 1) <= 2
			if reject {
				// Sends a list of 3 servers, where the second does not actually run.
				// This server is going to reject the connect (with auth error), so
				// client will move to 2nd, fail, then go to third...
				info = fmt.Sprintf("INFO {\"server_id\":\"foobar\",\"connect_urls\":[\"127.0.0.1:%d\",\"127.0.0.1:%d\",\"127.0.0.1:%d\"]}\r\n",
					ports[0], ports[1], ports[2])
			} else {
				// This third server will return the INFO with only the original server
				// and the third one, which will make the srvPool size shrink down to 2.
				info = fmt.Sprintf("INFO {\"server_id\":\"foobar\",\"connect_urls\":[\"127.0.0.1:%d\",\"127.0.0.1:%d\"]}\r\n",
					ports[0], ports[2])
			}
			conn.Write([]byte(info))

			// Read connect and ping commands sent from the client
			br := bufio.NewReaderSize(conn, 10*1024)
			br.ReadLine()
			br.ReadLine()

			if reject {
				conn.Write([]byte(fmt.Sprintf("-ERR '%s'\r\n", AUTHORIZATION_ERR)))
				conn.Close()
			} else {
				conn.Write([]byte(pongProto))
				br.ReadLine()
			}
		}
	}

	for _, l := range listeners {
		go srv(l)
	}

	time.Sleep(250 * time.Millisecond)

	nc, err := Connect(fmt.Sprintf("nats://127.0.0.1:%d", ports[0]))
	if err != nil {
		t.Fatalf("Error on connect: %v", err)
	}
	nc.Close()
	for _, l := range listeners {
		l.Close()
	}
	wg.Wait()
}

func TestLameDuckMode(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Could not listen on an ephemeral port: %v", err)
	}
	tl := l.(*net.TCPListener)
	defer tl.Close()

	addr := tl.Addr().(*net.TCPAddr)

	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		ldmInfos := []string{"INFO {\"ldm\":true}\r\n", "INFO {\"connect_urls\":[\"127.0.0.1:1234\"],\"ldm\":true}\r\n"}
		for _, ldmInfo := range ldmInfos {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			defer conn.Close()

			info := "INFO {\"server_id\":\"foobar\"}\r\n"
			conn.Write([]byte(info))

			// Read connect and ping commands sent from the client
			br := bufio.NewReaderSize(conn, 10*1024)
			br.ReadLine()
			br.ReadLine()
			conn.Write([]byte(pongProto))

			// Wait a bit and then send a INFO with LDM
			time.Sleep(100 * time.Millisecond)
			conn.Write([]byte(ldmInfo))
			br.ReadLine()
			conn.Close()
		}
	}()

	url := fmt.Sprintf("nats://127.0.0.1:%d", addr.Port)
	time.Sleep(100 * time.Millisecond)

	for _, test := range []struct {
		name  string
		curls bool
	}{
		{"without connect urls", false},
		{"with connect urls", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ch := make(chan bool, 1)
			errCh := make(chan error, 1)
			nc, err := Connect(url,
				DiscoveredServersHandler(func(nc *Conn) {
					ds := nc.DiscoveredServers()
					if !reflect.DeepEqual(ds, []string{"nats://127.0.0.1:1234"}) {
						errCh <- fmt.Errorf("wrong discovered servers: %q", ds)
					} else {
						errCh <- nil
					}
				}),
				LameDuckModeHandler(func(_ *Conn) {
					ch <- true
				}),
			)
			if err != nil {
				t.Fatalf("Expected to connect, got %v", err)
			}
			defer nc.Close()

			select {
			case <-ch:
			case <-time.After(2 * time.Second):
				t.Fatal("should have been notified of LDM")
			}
			select {
			case e := <-errCh:
				if !test.curls {
					t.Fatal("should not have received connect urls")
				} else if e != nil {
					t.Fatal(e.Error())
				}
			default:
				if test.curls {
					t.Fatal("should have received notification about discovered servers")
				}
			}

			nc.Close()
		})
	}
	wg.Wait()
}

// mockConn simulates a network connection that can fail and recover
// after a number of attempts.
type mockConn struct {
	failures          int
	temporaryFailures int
	data              []byte
}

func (mc *mockConn) Write(p []byte) (int, error) {
	if mc.failures < mc.temporaryFailures {
		mc.failures++
		return 0, &net.OpError{Op: "write", Net: "tcp", Err: errors.New("i/o timeout")}
	}
	mc.data = append(mc.data, p...)
	return len(p), nil
}

func (mc *mockConn) SetWriteDeadline(t time.Time) error { return nil }
func (mc *mockConn) Read(b []byte) (int, error)         { return 0, nil }
func (mc *mockConn) Close() error                       { return nil }
func (mc *mockConn) LocalAddr() net.Addr                { return nil }
func (mc *mockConn) RemoteAddr() net.Addr               { return nil }
func (mc *mockConn) SetDeadline(t time.Time) error      { return nil }
func (mc *mockConn) SetReadDeadline(t time.Time) error  { return nil }

func TestTimeoutWriterRecovery(t *testing.T) {
	mc := &mockConn{temporaryFailures: 2}
	tw := &timeoutWriter{
		timeout: time.Second,
		conn:    mc,
	}
	n, err := tw.Write([]byte("foo"))
	if err == nil {
		t.Fatal("Unexpected success")
	}
	if n != 0 {
		t.Fatalf("Expected 0 bytes, got %d", n)
	}
	n, err = tw.Write([]byte("bar"))
	if err == nil {
		t.Fatal("Unexpected success")
	}
	if n != 0 {
		t.Fatalf("Expected 0 bytes, got: %d", n)
	}

	// Should succeed since it was a temporary error.
	testData := []byte("quux")
	n, err = tw.Write(testData)
	if err != nil {
		t.Fatalf("Expected success, got: %v", err)
	}
	if n != len(testData) {
		t.Fatalf("Expected %d, got: %d", len(testData), n)
	}
	if !bytes.Equal(mc.data, testData) {
		t.Fatalf("Expected %q, got: %q", testData, mc.data)
	}
	testData2 := []byte("quuz")
	n, err = tw.Write(testData2)
	if err != nil {
		t.Fatalf("Expected success, got: %v", err)
	}
	if n != len(testData2) {
		t.Fatalf("Expected %d bytes written, got %d", len(testData2), n)
	}
	expectedData := append(testData, testData2...)
	if !bytes.Equal(mc.data, expectedData) {
		t.Fatalf("Expected data %q, got %q", expectedData, mc.data)
	}
}

func TestTimeoutWriterHandshakeDeadline(t *testing.T) {
	soon, late := time.Now().Add(time.Minute), time.Now().Add(time.Hour)
	for _, test := range []struct {
		name     string
		hdl      *time.Time
		deadline time.Time // Zero if the timeout applies.
		reset    time.Time
	}{
		{"none", nil, time.Time{}, time.Time{}},
		{"cleared", &time.Time{}, time.Time{}, time.Time{}},
		{"before timeout", &soon, soon, soon},
		{"after timeout", &late, time.Time{}, late},
	} {
		t.Run(test.name, func(t *testing.T) {
			dc := &deadlineConn{}
			tw := &timeoutWriter{conn: dc, timeout: 10 * time.Minute, hdl: test.hdl}
			start := time.Now()
			if _, err := tw.Write([]byte("foo")); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if len(dc.deadlines) != 2 {
				t.Fatalf("Expected 2 write deadlines, got %v", dc.deadlines)
			}
			deadline, reset := dc.deadlines[0], dc.deadlines[1]
			if test.deadline.IsZero() {
				if d := deadline.Sub(start); d < tw.timeout || d > tw.timeout+time.Minute {
					t.Fatalf("Expected write deadline in %v, got %v", tw.timeout, d)
				}
			} else if !deadline.Equal(test.deadline) {
				t.Fatalf("Expected write deadline %v, got %v", test.deadline, deadline)
			}
			if !reset.Equal(test.reset) {
				t.Fatalf("Expected write deadline to be reset to %v, got %v", test.reset, reset)
			}
		})
	}
}

// deadlineConn records the write deadlines that are set.
type deadlineConn struct {
	mockConn
	deadlines []time.Time
}

func (dc *deadlineConn) SetWriteDeadline(t time.Time) error {
	dc.deadlines = append(dc.deadlines, t)
	return nil
}

func TestValidateSubject(t *testing.T) {
	tests := []struct {
		name    string
		subject string
		wantErr bool
	}{
		{"valid short", "foo", false},
		{"valid with dots", "foo.bar.baz", false},
		{"valid long", "metrics.production.server01.cpu.usage.percent", false},
		{"empty string", "", true},
		{"contains space", "foo bar", true},
		{"contains tab", "foo\tbar", true},
		{"contains CR", "foo\rbar", true},
		{"contains LF", "foo\nbar", true},
		{"space at start", " foo", true},
		{"space at end", "foo ", true},
		{"tab at start", "\tfoo", true},
		{"newline at end", "foo\n", true},
		{"valid with wildcards", "foo.*.bar.>", false},
		{"valid with hyphen", "foo-bar-baz", false},
		{"valid with underscore", "foo_bar_baz", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSubject(tt.subject)
			if tt.wantErr {
				if !errors.Is(err, ErrBadSubject) {
					t.Errorf("validateSubject(%q) error = %v, want ErrBadSubject", tt.subject, err)
				}
				return
			}
			if err != nil {
				t.Errorf("validateSubject(%q) unexpected error: %v", tt.subject, err)
			}
		})
	}
}

func TestWriteBufferSize(t *testing.T) {
	opts := GetDefaultOptions()
	opts.WriteBufferSize = 64 * 1024
	opts.Servers = []string{"nats://127.0.0.1:4222"}
	nc := &Conn{Opts: opts}
	nc.newReaderWriter()

	if nc.bw.limit != 64*1024 {
		t.Fatalf("Expected write buffer limit of %d, got %d", 64*1024, nc.bw.limit)
	}
	if len(nc.br.buf) != defaultBufSize {
		t.Fatalf("Expected read buffer size of %d, got %d", defaultBufSize, len(nc.br.buf))
	}
}

func TestWriteBufferSizeDefault(t *testing.T) {
	opts := GetDefaultOptions()
	opts.WriteBufferSize = DefaultWriteBufSize
	opts.Servers = []string{"nats://127.0.0.1:4222"}
	nc := &Conn{Opts: opts}
	nc.newReaderWriter()

	if nc.bw.limit != defaultBufSize {
		t.Fatalf("Expected default write buffer limit of %d, got %d", defaultBufSize, nc.bw.limit)
	}
}

// errInProcessProvider is a stub InProcessConnProvider that always fails. Used
// to confirm Connect routes through InProcessConn and surfaces its errors.
type errInProcessProvider struct{ err error }

func (e *errInProcessProvider) InProcessConn() (net.Conn, error) { return nil, e.err }

// TestInProcessServerOption verifies that nats.InProcessServer wires the
// provider into Options. The happy path — reaching CONNECTED over an
// in-process conn — needs an in-process server and is not covered.
func TestInProcessServerOption(t *testing.T) {
	provider := &errInProcessProvider{err: errors.New("placeholder")}
	opts := Options{}
	if err := InProcessServer(provider)(&opts); err != nil {
		t.Fatalf("InProcessServer option returned error: %v", err)
	}
	if opts.InProcessServer == nil {
		t.Fatal("Expected InProcessServer to be stored on Options")
	}
	if opts.InProcessServer != InProcessConnProvider(provider) {
		t.Fatal("Expected stored provider to equal supplied provider")
	}
}

// TestInProcessServerConnectError verifies that errors from the provider's
// InProcessConn() call surface from Connect (wrapped, errors.Is-compatible).
func TestInProcessServerConnectError(t *testing.T) {
	providerErr := errors.New("provider broken")
	provider := &errInProcessProvider{err: providerErr}

	// URL is required for Options parsing but ignored when InProcessServer is set.
	_, err := Connect("nats://placeholder:4222", InProcessServer(provider))
	if err == nil {
		t.Fatal("Expected error from Connect when provider fails")
	}
	if !errors.Is(err, providerErr) {
		t.Fatalf("Expected error to wrap %v, got: %v", providerErr, err)
	}
}

// pipeProvider is an InProcessConnProvider that hands the server's side of
// each connection to serve. A net.Pipe has no buffer, so the client's writes
// block for as long as serve isn't reading.
type pipeProvider func(conn net.Conn)

func (serve pipeProvider) InProcessConn() (net.Conn, error) {
	cli, srv := net.Pipe()
	go serve(srv)
	return cli, nil
}

func TestConnectTimeoutServerNotReading(t *testing.T) {
	cert, pool := hostOnlyTLSCert(t)
	const timeout = 250 * time.Millisecond

	for _, test := range []struct {
		name string
		tls  bool
		opts []Option
	}{
		{"default flusher timeout", false, nil},
		{"no flusher timeout", false, []Option{FlusherTimeout(0)}},
		{"tls", true, []Option{Secure(&tls.Config{RootCAs: pool, ServerName: "localhost"})}},
	} {
		t.Run(test.name, func(t *testing.T) {
			conns := make(chan net.Conn, 1)
			tlsErrCh := make(chan error, 1)
			provider := pipeProvider(func(conn net.Conn) {
				conns <- conn
				fmt.Fprintf(conn, "INFO {\"tls_required\":%v}\r\n", test.tls)
				if test.tls {
					tlsErrCh <- tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{cert}}).Handshake()
				}
			})

			errCh := make(chan error, 1)
			start := time.Now()
			go func() {
				nc, err := Connect(_EMPTY_, append(test.opts, InProcessServer(provider), Timeout(timeout))...)
				if err == nil {
					nc.Close()
				}
				errCh <- err
			}()
			conn := <-conns
			defer conn.Close()

			select {
			case err := <-errCh:
				if !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("Expected %v, got: %v", os.ErrDeadlineExceeded, err)
				}
				if elapsed := time.Since(start); elapsed < timeout {
					t.Fatalf("Expected connect to wait for %v, took %v", timeout, elapsed)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("Connect did not return after its timeout of %v", timeout)
			}
			// Must have stalled after the TLS handshake, not during it.
			if test.tls {
				if err := <-tlsErrCh; err != nil {
					t.Fatalf("Error on TLS handshake: %v", err)
				}
			}
		})
	}
}

func TestReconnectTimeoutServerNotReading(t *testing.T) {
	const timeout = 250 * time.Millisecond

	var attempts atomic.Int32
	stalled := make(chan net.Conn, 1)
	provider := pipeProvider(func(conn net.Conn) {
		conn.Write([]byte("INFO {}\r\n"))
		if attempts.Add(1) > 1 {
			select {
			case stalled <- conn:
			default:
				conn.Close()
			}
			return
		}
		// Accept the first connection, then drop it.
		br := bufio.NewReader(conn)
		for range 2 {
			br.ReadString('\n')
		}
		conn.Write([]byte(pongProto))
		conn.Close()
	})

	errCh := make(chan error, 1)
	start := time.Now()
	nc, err := Connect(_EMPTY_, InProcessServer(provider), Timeout(timeout),
		MaxReconnects(-1), ReconnectWait(10*time.Millisecond), ReconnectJitter(0, 0),
		ReconnectErrHandler(func(_ *Conn, err error) {
			select {
			case errCh <- err:
			default:
			}
		}))
	if err != nil {
		t.Fatalf("Error on connect: %v", err)
	}
	defer nc.Close()

	conn := <-stalled
	defer conn.Close()
	select {
	case err := <-errCh:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Expected %v, got: %v", os.ErrDeadlineExceeded, err)
		}
		if elapsed := time.Since(start); elapsed < timeout {
			t.Fatalf("Expected reconnect attempt to wait for %v, took %v", timeout, elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("Reconnect attempt did not end after its timeout of %v", timeout)
	}

	// The failed attempt must not leave its connection open.
	conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := conn.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("Expected %v, got: %v", io.EOF, err)
	}
}

// TestParseServerURLPreservesTLSName covers the implicit-IP-URL → preserved-
// hostname behavior in parseServerURL: when a gossiped (implicit) server URL
// is an IP and the connection is secure, the entry's tlsName is set to the
// hostname of the currently-connected URL so the TLS handshake (later, at
// nats.go:2533) uses that hostname for ServerName verification instead of
// the dialed IP. This is the same invariant the integration test
// TestReconnectTLSHostNoIP exercises end-to-end (skipped: needs per-server
// cluster config asymmetry the testservice does not expose); the white-box
// form covers the same 14-line correctness boundary without the scaffolding.
func TestParseServerURLPreservesTLSName(t *testing.T) {
	current, err := url.Parse("tls://localhost:5222")
	if err != nil {
		t.Fatalf("could not parse current URL: %v", err)
	}
	nc := &Conn{current: &Server{URL: current}}

	cases := []struct {
		name         string
		input        string
		implicit     bool
		saveTLSName  bool
		expectedName string
	}{
		{"gossiped IP secure", "tls://127.0.0.1:5224", true, true, "localhost"},
		{"gossiped hostname secure", "tls://other.example.com:5224", true, true, ""},
		{"gossiped IP insecure", "tls://127.0.0.1:5224", true, false, ""},
		{"explicit IP", "tls://127.0.0.1:5224", false, true, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, err := nc.parseServerURL(tc.input, tc.implicit, tc.saveTLSName)
			if err != nil {
				t.Fatalf("parseServerURL: %v", err)
			}
			if s.tlsName != tc.expectedName {
				t.Fatalf("tlsName = %q, want %q", s.tlsName, tc.expectedName)
			}
			if s.isImplicit != tc.implicit {
				t.Fatalf("isImplicit = %v, want %v", s.isImplicit, tc.implicit)
			}
		})
	}
}

// TestProcessInfoPropagatesTLSNameFromIPEntry verifies that a server learned
// through INFO connect_urls while connected through an implicit IP entry
// inherits that entry's tlsName, so a later reconnect to it still verifies
// the certificate against the original hostname.
func TestProcessInfoPropagatesTLSNameFromIPEntry(t *testing.T) {
	opts := GetDefaultOptions()
	opts.Url = "tls://nats.example.com:4222"
	opts.NoRandomize = true
	nc := &Conn{Opts: opts}
	if err := nc.setupServerPool(); err != nil {
		t.Fatalf("Problem setting up Server Pool: %v", err)
	}

	poolServer := func(hostPort string) *Server {
		t.Helper()
		for _, s := range nc.srvPool {
			if s.URL.Host == hostPort {
				return s
			}
		}
		t.Fatalf("Server %q not in pool", hostPort)
		return nil
	}
	info := func(urls ...string) string {
		b, _ := json.Marshal(map[string]any{"connect_urls": urls})
		return string(b)
	}

	// Connected through the hostname: IPs learned get its name.
	if err := nc.processInfo(info("10.0.0.1:4222", "10.0.0.2:4222")); err != nil {
		t.Fatalf("processInfo: %v", err)
	}
	for _, hp := range []string{"10.0.0.1:4222", "10.0.0.2:4222"} {
		if got := poolServer(hp).tlsName; got != "nats.example.com" {
			t.Fatalf("tlsName for %s = %q, want %q", hp, got, "nats.example.com")
		}
	}

	// Reconnected through an IP entry, then a server comes back on a new IP.
	nc.current = poolServer("10.0.0.2:4222")
	if err := nc.processInfo(info("10.0.0.2:4222", "10.0.0.3:4222")); err != nil {
		t.Fatalf("processInfo: %v", err)
	}
	if got := poolServer("10.0.0.3:4222").tlsName; got != "nats.example.com" {
		t.Fatalf("tlsName for new IP = %q, want %q", got, "nats.example.com")
	}

	// An IP entry without a tlsName has nothing to pass on.
	nc.current = poolServer("10.0.0.3:4222")
	nc.current.tlsName = _EMPTY_
	if err := nc.processInfo(info("10.0.0.3:4222", "10.0.0.4:4222")); err != nil {
		t.Fatalf("processInfo: %v", err)
	}
	if got := poolServer("10.0.0.4:4222").tlsName; got != _EMPTY_ {
		t.Fatalf("tlsName for new IP = %q, want empty", got)
	}
}

// hostOnlyTLSCert mints a self-signed cert carrying a single "localhost" DNS
// SAN and deliberately no IP SANs, so verifying it against an IP-form
// ServerName fails. Returns the server cert and a pool trusting it.
func hostOnlyTLSCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

// A WebSocket connection never starts TLS after its INFO: a wss:// one does it
// before the HTTP upgrade.
func TestTLSAfterInfoWebSocket(t *testing.T) {
	nc := &Conn{Opts: GetDefaultOptions(), ws: true}
	nc.Opts.Secure = true
	nc.info.TLSRequired = true
	if nc.tlsAfterInfo() {
		t.Fatal("tlsAfterInfo is true for a WebSocket connection")
	}
}

// TestMakeTLSConnUsesPreservedTLSName covers the consumer side of the tlsName
// invariant: parseServerURL records the originally-dialed hostname on a pool
// entry (see TestParseServerURLPreservesTLSName), and makeTLSConn must use it
// as the TLS ServerName rather than the IP it is dialing.
//
// This is what lets a client reconnect over TLS to a server the cluster
// gossiped as a bare IP, against a cert that only has hostname SANs.
func TestMakeTLSConnUsesPreservedTLSName(t *testing.T) {
	for _, tc := range []struct {
		name      string
		tlsName   string
		expectErr bool
	}{
		// Dialed by IP, but tlsName carries the hostname the pool entry was
		// discovered from: handshake must verify against "localhost".
		{"preserved name is used", "localhost", false},
		// Without it, ServerName falls back to the dialed IP, which the cert
		// does not cover. Guards against the assignment being dropped.
		{"no preserved name fails against IP", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srvCert, pool := hostOnlyTLSCert(t)

			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen: %v", err)
			}
			defer ln.Close()

			sniCh := make(chan string, 1)
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				srv := tls.Server(conn, &tls.Config{
					Certificates: []tls.Certificate{srvCert},
					GetConfigForClient: func(chi *tls.ClientHelloInfo) (*tls.Config, error) {
						sniCh <- chi.ServerName
						return nil, nil
					},
				})
				srv.Handshake()
			}()

			raw, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer raw.Close()

			u, err := url.Parse("tls://" + ln.Addr().String())
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			nc := &Conn{
				Opts:    Options{TLSConfig: &tls.Config{RootCAs: pool}},
				conn:    raw,
				current: &Server{URL: u, tlsName: tc.tlsName},
			}
			nc.newReaderWriter()

			err = nc.makeTLSConn()
			if tc.expectErr {
				if err == nil {
					t.Fatal("Expected TLS handshake to fail without a preserved tlsName")
				}
				return
			}
			if err != nil {
				t.Fatalf("makeTLSConn: %v", err)
			}

			select {
			case sni := <-sniCh:
				if sni != "localhost" {
					t.Fatalf("SNI = %q, want %q", sni, "localhost")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Did not receive ClientHello")
			}
		})
	}
}

type failDialer struct {
	attempts chan struct{}
}

func (d *failDialer) Dial(network, address string) (net.Conn, error) {
	select {
	case d.attempts <- struct{}{}:
	default:
	}
	return nil, errors.New("dial failed")
}

func TestRequestCleanupOnSendError(t *testing.T) {
	for _, test := range []struct {
		name string
		want error
	}{
		{"subscribe", ErrConnectionClosed},
		{"publish", ErrReconnectBufExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			nc, err := Connect(DefaultURL, SetCustomDialer(&failDialer{}),
				RetryOnFailedConnect(true), ReconnectBufSize(-1))
			if err != nil {
				t.Fatal(err)
			}
			if test.want == ErrConnectionClosed {
				// Fail the initial response subscription.
				nc.Close()
			} else {
				defer nc.Close()
			}

			if _, err := nc.Request("foo", nil, time.Second); err != test.want {
				t.Fatalf("Request returned %v, want %v", err, test.want)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if _, err := nc.RequestWithContext(ctx, "foo", nil); err != test.want {
				t.Fatalf("RequestWithContext returned %v, want %v", err, test.want)
			}
			nc.mu.RLock()
			defer nc.mu.RUnlock()
			if n := len(nc.respMap); n != 0 {
				t.Fatalf("%d pending requests after send errors, want 0", n)
			}
		})
	}
}

func TestForceReconnectRestoresBackoff(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
	}{
		{"ReconnectWait", nil},
		{"CustomReconnectDelay", []Option{CustomReconnectDelay(func(int) time.Duration { return time.Hour })}},
		{"ReconnectToServer", []Option{ReconnectToServer(func(servers []Server, _ ServerInfo) (*Server, time.Duration) {
			return &servers[0], time.Hour
		})}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dialer := &failDialer{attempts: make(chan struct{}, 16)}
			opts := append([]Option{
				SetCustomDialer(dialer),
				RetryOnFailedConnect(true),
				MaxReconnects(-1),
				ReconnectWait(time.Hour),
				ReconnectJitter(0, 0),
			}, test.opts...)
			nc, err := Connect(DefaultURL, opts...)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer nc.Close()

			waitForDial := func() {
				t.Helper()
				select {
				case <-dialer.attempts:
				case <-time.After(3 * time.Second):
					t.Fatal("ForceReconnect did not interrupt the backoff")
				}
			}
			// Initial failed connect.
			waitForDial()
			for i := range 2 {
				if err := nc.ForceReconnect(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				waitForDial()
				select {
				case <-dialer.attempts:
					t.Fatalf("Backoff skipped after forced attempt %d", i+1)
				case <-time.After(100 * time.Millisecond):
				}
			}

			nc.Close()
			if err := nc.ForceReconnect(); !errors.Is(err, ErrConnectionClosed) {
				t.Fatalf("Expected %v, got: %v", ErrConnectionClosed, err)
			}
		})
	}
}

// A publish with headers made before the first successful connect must be
// buffered like any other publish, not rejected with ErrHeadersNotSupported.
// While the client is still performing the initial connect
// (RetryOnFailedConnect), it has not received any server INFO yet, so
// nc.info is the zero value and a headers check against it would always
// fail. See #2281.
func TestPublishWithHeadersBeforeFirstConnect(t *testing.T) {
	dialer := &failDialer{attempts: make(chan struct{}, 16)}
	nc, err := Connect(DefaultURL,
		SetCustomDialer(dialer),
		RetryOnFailedConnect(true),
		MaxReconnects(-1),
		ReconnectWait(10*time.Millisecond),
		ReconnectJitter(0, 0),
	)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	defer nc.Close()

	// Wait for the initial connect attempt, so we are really in the
	// initial-connect phase with a zero ServerInfo.
	select {
	case <-dialer.attempts:
	case <-time.After(3 * time.Second):
		t.Fatal("No initial connect attempt")
	}
	if nc.Status() != RECONNECTING {
		t.Fatalf("Status = %v, want RECONNECTING", nc.Status())
	}
	if nc.HeadersSupported() {
		t.Fatal("HeadersSupported() is true before any INFO was received")
	}

	msg := NewMsg("foo")
	msg.Header.Set("X-Test", "1")
	if err := nc.PublishMsg(msg); err != nil {
		t.Fatalf("PublishMsg with headers before first connect: %v, want it buffered (nil)", err)
	}
	if err := nc.Publish("foo", []byte("hello")); err != nil {
		t.Fatalf("Publish without headers before first connect: %v", err)
	}
}

// A tls:// URL given through SetServerPool makes the client ask for TLS from
// every server, as one given at connect does.
func TestSetServerPoolWithTLSURLAsksForTLS(t *testing.T) {
	for _, test := range []struct {
		name   string
		urls   []string
		secure bool
		reason string
	}{
		{"tls URL", []string{"nats://localhost:4222", "tls://localhost:4223"}, true, "the URL tls://localhost:4223 asks for TLS"},
		{"plaintext only", []string{"nats://localhost:4222"}, false, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			nc := &Conn{Opts: GetDefaultOptions()}
			if err := nc.SetServerPool(test.urls); err != nil {
				t.Fatalf("SetServerPool: %v", err)
			}
			if nc.Opts.Secure != test.secure {
				t.Fatalf("Secure = %v, expected %v", nc.Opts.Secure, test.secure)
			}
			if test.secure && nc.Opts.TLSConfig == nil {
				t.Fatal("Expected a default TLS configuration")
			}
			if nc.tlsReason != test.reason {
				t.Fatalf("tlsReason = %q, expected %q", nc.tlsReason, test.reason)
			}
		})
	}
}

// Servers listed over a wss:// connection are dialed with wss://, also when
// the wss:// URL came from SetServerPool and one of them was learned earlier
// without TLS.
func TestSetServerPoolWSSDiscoveredServersUseTLS(t *testing.T) {
	nc := &Conn{Opts: GetDefaultOptions(), ws: true}
	if err := nc.SetServerPool([]string{"wss://localhost:8443", "ws://localhost:8080"}); err != nil {
		t.Fatalf("SetServerPool: %v", err)
	}
	server := func(hostPort string) *Server {
		t.Helper()
		for _, s := range nc.srvPool {
			if s.URL.Host == hostPort {
				return s
			}
		}
		t.Fatalf("Server %q not in pool", hostPort)
		return nil
	}
	info := func(urls ...string) string {
		b, _ := json.Marshal(map[string]any{"connect_urls": urls})
		return string(b)
	}

	nc.current = server("localhost:8080")
	if err := nc.processInfo(info("localhost:8081")); err != nil {
		t.Fatalf("processInfo: %v", err)
	}
	if got := server("localhost:8081").URL.Scheme; got != wsScheme {
		t.Fatalf("Listed over ws://: scheme %q, expected %q", got, wsScheme)
	}

	nc.current = server("localhost:8443")
	if err := nc.processInfo(info("localhost:8081", "localhost:8082")); err != nil {
		t.Fatalf("processInfo: %v", err)
	}
	for _, hp := range []string{"localhost:8081", "localhost:8082"} {
		if got := server(hp).URL.Scheme; got != wsSchemeTLS {
			t.Fatalf("Listed over wss://: %s has scheme %q, expected %q", hp, got, wsSchemeTLS)
		}
	}
}

func TestSetServerPoolTLSURLKeepsState(t *testing.T) {
	t.Run("refused pool changes nothing", func(t *testing.T) {
		nc := &Conn{Opts: GetDefaultOptions()}
		err := nc.SetServerPool([]string{"tls://localhost:4223", "ws://localhost:8080"})
		if !errors.Is(err, ErrMixingWebsocketSchemes) {
			t.Fatalf("Expected %v, got %v", ErrMixingWebsocketSchemes, err)
		}
		if nc.Opts.Secure || nc.Opts.TLSConfig != nil || nc.tlsReason != _EMPTY_ {
			t.Fatal("Expected a refused pool to leave TLS off")
		}
	})
	t.Run("user TLS config kept, scheme case ignored, never turned off", func(t *testing.T) {
		tc := &tls.Config{ServerName: "example"}
		opts := GetDefaultOptions()
		opts.TLSConfig = tc
		nc := &Conn{Opts: opts}
		if err := nc.SetServerPool([]string{"nats://localhost:4222", "TLS://localhost:4223"}); err != nil {
			t.Fatalf("SetServerPool: %v", err)
		}
		if !nc.Opts.Secure || nc.Opts.TLSConfig != tc {
			t.Fatalf("Expected TLS with the given configuration, Secure=%v", nc.Opts.Secure)
		}
		if err := nc.SetServerPool([]string{"nats://localhost:4222"}); err != nil {
			t.Fatalf("SetServerPool: %v", err)
		}
		if !nc.Opts.Secure {
			t.Fatal("Expected a pool without a TLS URL to keep TLS")
		}
	})
}

// On 32-bit platforms int cannot hold every num_deleted value the server can
// report (e.g. for a stream with MaxMsgsPerSubject=1 and heavy churn). Such
// values must be capped at math.MaxInt instead of failing to decode.
func TestStreamStateNumDeletedOverflow(t *testing.T) {
	tests := []struct {
		name       string
		numDeleted int64
	}{
		{name: "zero", numDeleted: 0},
		{name: "max int32", numDeleted: math.MaxInt32},
		{name: "above int32", numDeleted: 1 << 32},
		{name: "max int64", numDeleted: math.MaxInt64},
		{name: "negative", numDeleted: -1},
		{name: "below int32", numDeleted: -(1 << 32)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data := fmt.Appendf(nil, `{"messages":5,"last_seq":10,"consumer_count":3,"num_deleted":%d,"deleted":[2,4]}`, test.numDeleted)

			var state StreamState
			if err := json.Unmarshal(data, &state); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			want := test.numDeleted
			if want > math.MaxInt {
				want = math.MaxInt
			} else if want < math.MinInt {
				want = math.MinInt
			}
			if int64(state.NumDeleted) != want {
				t.Fatalf("Invalid NumDeleted; want: %d; got: %d", want, state.NumDeleted)
			}
			if state.Msgs != 5 || state.LastSeq != 10 || state.Consumers != 3 || len(state.Deleted) != 2 {
				t.Fatalf("Other fields not decoded correctly: %+v", state)
			}
		})
	}

	// A response without num_deleted leaves the field untouched, as for any
	// other field.
	state := StreamState{NumDeleted: 7}
	if err := json.Unmarshal([]byte(`{"messages":1}`), &state); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if state.NumDeleted != 7 || state.Msgs != 1 {
		t.Fatalf("Unexpected state: %+v", state)
	}
}

func TestClosedHandlerSetAfterAsyncSubClosed(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Could not listen on an ephemeral port: %v", err)
	}
	defer l.Close()
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				conn.Write([]byte("INFO {\"server_id\":\"foobar\"}\r\n"))
				br := bufio.NewReaderSize(conn, 10*1024)
				br.ReadLine()
				br.ReadLine()
				conn.Write([]byte(pongProto))
				io.Copy(io.Discard, br)
			}()
		}
	}()
	url := fmt.Sprintf("nats://%s", l.Addr())

	for _, test := range []struct {
		name           string
		close          func(*Conn, *Subscription)
		handlerAtClose bool
	}{
		{"unsubscribe", func(_ *Conn, s *Subscription) { s.Unsubscribe() }, false},
		{"unsubscribe with handler at close", func(_ *Conn, s *Subscription) { s.Unsubscribe() }, true},
		{"conn close", func(nc *Conn, _ *Subscription) { nc.Close() }, false},
		{"conn close with handler at close", func(nc *Conn, _ *Subscription) { nc.Close() }, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			nc, err := Connect(url)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer nc.Close()
			s, err := nc.Subscribe("foo", func(*Msg) {})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			closed := make(chan string, 2)
			waitClosed := func() {
				t.Helper()
				select {
				case subject := <-closed:
					if subject != "foo" {
						t.Fatalf("Expected subject 'foo', got %q", subject)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("Closed handler not called")
				}
			}
			if test.handlerAtClose {
				s.SetClosedHandler(func(subject string) { closed <- subject })
				test.close(nc, s)
			} else {
				test.close(nc, s)
				// Wait for the delivery goroutine to exit having found no handler.
				deadline := time.Now().Add(2 * time.Second)
				for {
					s.mu.Lock()
					missed := s.pDoneMissed
					s.mu.Unlock()
					if missed {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("Delivery goroutine did not exit")
					}
					time.Sleep(10 * time.Millisecond)
				}
				// The handler takes a lock held by the caller of
				// SetClosedHandler, so it must not be called inline.
				var mu sync.Mutex
				mu.Lock()
				s.SetClosedHandler(func(subject string) {
					mu.Lock()
					defer mu.Unlock()
					closed <- subject
				})
				mu.Unlock()
			}
			waitClosed()

			// The close has been reported, so this one is not called.
			s.SetClosedHandler(func(subject string) { closed <- subject })
			select {
			case <-closed:
				t.Fatal("Closed handler called after the close was reported")
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}

func TestConnectHandlesServerPing(t *testing.T) {
	tests := []struct {
		name  string
		reply string
		err   error
	}{
		{"pong", pongProto, nil},
		{"auth error", "-ERR 'Authorization Violation'\r\n", ErrAuthorization},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen: %v", err)
			}
			defer l.Close()

			const timeout = 2 * time.Second
			errCh := make(chan error, 1)
			done := make(chan struct{})
			defer close(done)
			go func() {
				conn, err := l.Accept()
				if err != nil {
					errCh <- err
					return
				}
				defer conn.Close()
				if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
					errCh <- err
					return
				}
				if _, err := conn.Write([]byte("INFO {\"server_id\":\"foobar\"}\r\n")); err != nil {
					errCh <- err
					return
				}
				br := bufio.NewReader(conn)
				if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, "CONNECT ") {
					errCh <- fmt.Errorf("expected CONNECT, got %q (%v)", line, err)
					return
				}
				if line, err := br.ReadString('\n'); err != nil || line != pingProto {
					errCh <- fmt.Errorf("expected PING, got %q (%v)", line, err)
					return
				}
				// Send the server's PING before replying to the client.
				if _, err := conn.Write([]byte(pingProto)); err != nil {
					errCh <- err
					return
				}
				if line, err := br.ReadString('\n'); err != nil || line != pongProto {
					errCh <- fmt.Errorf("expected PONG, got %q (%v)", line, err)
					return
				}
				_, err = conn.Write([]byte(test.reply))
				errCh <- err
				<-done
			}()

			nc, err := Connect(l.Addr().String(), NoReconnect(), Timeout(timeout))
			if nc != nil {
				defer nc.Close()
			}
			if !errors.Is(err, test.err) {
				t.Fatalf("Expected %v, got %v", test.err, err)
			}
			select {
			case err := <-errCh:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(timeout):
				t.Fatal("Timed out waiting for server")
			}
		})
	}
}

type pongFailDialer struct {
	writeErr error
	pongCnt  atomic.Int32
}

func (d *pongFailDialer) Dial(network, address string) (net.Conn, error) {
	c, err := net.Dial(network, address)
	if err != nil {
		return nil, err
	}
	return &pongFailConn{Conn: c, dialer: d}, nil
}

type pongFailConn struct {
	net.Conn
	dialer *pongFailDialer
}

func (c *pongFailConn) Write(b []byte) (int, error) {
	if string(b) == pongProto {
		c.dialer.pongCnt.Add(1)
		return 0, c.dialer.writeErr
	}
	return c.Conn.Write(b)
}

func TestConnectHandlesServerPingWriteError(t *testing.T) {
	writeErr := errors.New("write pong failed")
	tests := []struct {
		name       string
		serverData string
		err        error
	}{
		{"ping then auth error", pingProto + "-ERR 'Authorization Violation'\r\n", ErrAuthorization},
		{"multiple pings then auth error", pingProto + pingProto + "-ERR 'Authorization Violation'\r\n", ErrAuthorization},
		{"ping then eof", pingProto, writeErr},
		{"ping then pong", pingProto + pongProto, writeErr},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen: %v", err)
			}
			defer l.Close()

			const timeout = 2 * time.Second
			errCh := make(chan error, 1)
			go func() {
				conn, err := l.Accept()
				if err != nil {
					errCh <- err
					return
				}
				defer conn.Close()
				if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
					errCh <- err
					return
				}
				if _, err := conn.Write([]byte("INFO {\"server_id\":\"foobar\"}\r\n")); err != nil {
					errCh <- err
					return
				}
				br := bufio.NewReader(conn)
				if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, "CONNECT ") {
					errCh <- fmt.Errorf("expected CONNECT, got %q (%v)", line, err)
					return
				}
				if line, err := br.ReadString('\n'); err != nil || line != pingProto {
					errCh <- fmt.Errorf("expected PING, got %q (%v)", line, err)
					return
				}
				// Send PING and the follow-up reply, then close without waiting for PONG.
				_, err = conn.Write([]byte(test.serverData))
				errCh <- err
			}()

			dialer := &pongFailDialer{writeErr: writeErr}
			nc, err := Connect(l.Addr().String(), NoReconnect(), Timeout(timeout), SetCustomDialer(dialer))
			if nc != nil {
				defer nc.Close()
			}
			if !errors.Is(err, test.err) {
				t.Fatalf("Expected %v, got %v", test.err, err)
			}
			if got := dialer.pongCnt.Load(); got != 1 {
				t.Fatalf("Expected 1 PONG write attempt, got %d", got)
			}
			select {
			case err := <-errCh:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(timeout):
				t.Fatal("Timed out waiting for server")
			}
		})
	}
}

func TestConnectHandlesServerPingTimeout(t *testing.T) {
	tests := []struct {
		name     string
		repeated bool
	}{
		{"ping then silence", false},
		{"repeated pings", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen: %v", err)
			}
			defer l.Close()

			const timeout = 150 * time.Millisecond
			errCh := make(chan error, 1)
			done := make(chan struct{})
			serverDone := make(chan struct{})
			go func() {
				defer close(serverDone)
				conn, err := l.Accept()
				if err != nil {
					errCh <- err
					return
				}
				defer conn.Close()
				if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
					errCh <- err
					return
				}
				if _, err := conn.Write([]byte("INFO {\"server_id\":\"foobar\"}\r\n")); err != nil {
					errCh <- err
					return
				}
				br := bufio.NewReader(conn)
				if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, "CONNECT ") {
					errCh <- fmt.Errorf("expected CONNECT, got %q (%v)", line, err)
					return
				}
				if line, err := br.ReadString('\n'); err != nil || line != pingProto {
					errCh <- fmt.Errorf("expected PING, got %q (%v)", line, err)
					return
				}

				if !test.repeated {
					// Send a server PING, verify the client's PONG, then never reply to CONNECT.
					if _, err := conn.Write([]byte(pingProto)); err != nil {
						errCh <- err
						return
					}
					if line, err := br.ReadString('\n'); err != nil || line != pongProto {
						errCh <- fmt.Errorf("expected PONG, got %q (%v)", line, err)
						return
					}
					errCh <- nil
					<-done
					return
				}

				// Keep sending PINGs without ever sending a CONNECT reply.
				pongs := 0
				for {
					if _, err := conn.Write([]byte(pingProto)); err != nil {
						break
					}
					line, err := br.ReadString('\n')
					if err != nil {
						break
					}
					if line != pongProto {
						errCh <- fmt.Errorf("expected PONG, got %q", line)
						return
					}
					pongs++
					if pongs >= 2 {
						select {
						case <-done:
							errCh <- nil
							return
						case <-time.After(10 * time.Millisecond):
						}
					}
				}
				if pongs < 2 {
					errCh <- fmt.Errorf("expected at least 2 PONG replies, got %d", pongs)
					return
				}
				errCh <- nil
			}()

			nc, err := Connect(l.Addr().String(), NoReconnect(), Timeout(timeout))
			close(done)
			if nc != nil {
				nc.Close()
			}
			<-serverDone

			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Expected %v, got %v", os.ErrDeadlineExceeded, err)
			}
			if err := <-errCh; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestParseInt64Overflow(t *testing.T) {
	// Subscription IDs are parsed into int64 and callers use -1 as the error
	// sentinel, so anything above MaxInt64 must be rejected before it wraps.
	for _, s := range []string{
		"9223372036854775808",  // MaxInt64+1.
		"18446744073709551617", // Wraps to 1 with uint64 arithmetic.
		"999999999999999999999999999999999999",
	} {
		if got := parseInt64([]byte(s)); got != -1 {
			t.Errorf("parseInt64(%q) = %d, want -1", s, got)
		}
	}
	if got := parseInt64([]byte("9223372036854775807")); got != math.MaxInt64 {
		t.Errorf("MaxInt64: got %d, want %d", got, int64(math.MaxInt64))
	}
}
