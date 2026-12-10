package amqp

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestSenderSendCancelledAfterMuxExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &Conn{peerMaxFrameSize: 65536}
		sender := &Sender{
			l: link{
				session: &Session{conn: conn},
				close:   make(chan struct{}),
				done:    make(chan struct{}),
			},
			transfers: make(chan transferEnvelope),
			rollback:  make(chan struct{}),
		}
		defer close(sender.l.close)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			result <- sender.Send(ctx, NewMessage([]byte("test")), nil)
		}()

		// The connection writer skips the transfer if its context has ended.
		transfer := <-sender.transfers
		cancel()
		_, transfer.FrameCtx.Err = conn.getWriteTimeout(transfer.FrameCtx.Ctx)
		close(transfer.FrameCtx.Done)

		// Wait for Send to attempt the rollback before signaling that the mux exited.
		synctest.Wait()
		close(sender.l.done)
		synctest.Wait()

		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Send returned %v, want context.Canceled", err)
			}
		default:
			t.Fatal("Send is still waiting for rollback after the sender mux exited")
		}
	})
}
