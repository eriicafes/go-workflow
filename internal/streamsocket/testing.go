package streamsocket

import (
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// WaitOpen waits until session has opened its first socket or gone without
// one. It is for tests, before the first write.
func WaitOpen(session worlds.StreamWriteSession) {
	if w, ok := session.(*writer); ok && w.dial != nil {
		<-w.dial.done
	}
}

// WaitEnding waits until the server has drained or closed session's open
// socket. It is for tests, between writes.
func WaitEnding(session worlds.StreamWriteSession) {
	conn := session.(*writer).dial.conn
	for !conn.draining() {
		select {
		case <-conn.ended:
			return
		case <-time.After(time.Millisecond):
		}
	}
}
