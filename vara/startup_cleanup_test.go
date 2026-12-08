package vara

import (
	"bytes"
	"io"
	"net"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
	"time"
)

func closedPort(t *testing.T) int {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	return port
}

func publisherCount() int {
	var b bytes.Buffer
	pprof.Lookup("goroutine").WriteTo(&b, 2)
	return strings.Count(b.String(), "github.com/n8jja/Pat-Vara/vara.newPubSub.func1")
}

func TestFailedStartupDoesNotRetainPublishers(t *testing.T) {
	before := publisherCount()
	port := closedPort(t)
	for i := 0; i < 200; i++ {
		modem, err := NewModem("varahf", "N0CALL", ModemConfig{Host: "127.0.0.1", CmdPort: port})
		if err == nil {
			modem.Close()
			t.Fatal("expected command port connection to fail")
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		runtime.GC()
		if got := publisherCount(); got <= before {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("publisher goroutines: before %d, after %d", before, got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDataPortFailureClosesCommandConnection(t *testing.T) {
	dataPort := closedPort(t)
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	result := make(chan error, 1)
	go func() {
		_, err := NewModem("varahf", "N0CALL", ModemConfig{Host: "127.0.0.1", CmdPort: ln.Addr().(*net.TCPAddr).Port, DataPort: dataPort})
		result <- err
	}()
	peer, err := ln.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := <-result; err == nil {
		t.Fatal("expected data port connection to fail")
	}
	peer.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("command peer read: got %v, want EOF", err)
	}
}

func TestFailedStartupCleanupClosesBothConnections(t *testing.T) {
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var clients, peers [2]*net.TCPConn
	for i := range clients {
		clients[i], err = net.DialTCP("tcp4", nil, ln.Addr().(*net.TCPAddr))
		if err != nil {
			t.Fatal(err)
		}
		defer clients[i].Close()
		peers[i], err = ln.AcceptTCP()
		if err != nil {
			t.Fatal(err)
		}
		defer peers[i].Close()
	}
	m := &Modem{cmdConn: clients[0], dataConn: clients[1], cmds: newPubSub()}
	m.closeFailedStart()
	for _, peer := range peers {
		peer.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("peer read: got %v, want EOF", err)
		}
	}
}
