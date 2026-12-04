package main

import (
	"bytes"
	"context"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// connectorStub stands in for the connectors started by EventLoop.execute.
// A generated testify mock is not used on purpose: it formats every call argument with fmt, which reads the
// shared *sync.WaitGroup while EventLoop and the other connectors call wg.Add / wg.Done (a data race under -race).
type connectorStub struct {
	executeCount atomic.Int32
	onExecute    func(ctx context.Context)
}

func (stub *connectorStub) execute(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	stub.executeCount.Add(1)
	if stub.onExecute != nil {
		stub.onExecute(ctx)
	}
}

func TestEventLoopExecute(t *testing.T) {
	t.Run("EventLoop execute", func(t *testing.T) {
		// Keep SIGINT handled by the test for its whole duration, so the signal sent below can never fall back
		// to the default action and kill the test binary, even if EventLoop stops handling it.
		testSignals := make(chan os.Signal, 1)
		signal.Notify(testSignals, syscall.SIGINT)
		defer signal.Stop(testSignals)

		signallingConnector := &connectorStub{
			onExecute: func(ctx context.Context) {
				// Connectors are started only after EventLoop has subscribed to SIGINT, and it cannot unsubscribe
				// before this connector returns, so the signal always reaches it.
				assert.NoError(t, syscall.Kill(syscall.Getpid(), syscall.SIGINT))

				select {
				case <-ctx.Done():
				case <-time.After(10 * time.Second):
					t.Error("EventLoop did not cancel the context after SIGINT")
				}
			},
		}
		connector := &connectorStub{}

		connectorPool := [ConnectorPoolSize]ConnectorInterface{signallingConnector}
		for i := 1; i < ConnectorPoolSize; i++ {
			connectorPool[i] = connector
		}

		scoresChangesFeedWriter := NewMockScoresChangesFeedWriterInterface(t)
		scoresChangesFeedWriter.On("execute", mock.Anything).Return().Once()

		eventloop := EventLoop{
			out:                     &bytes.Buffer{},
			connectorsPool:          connectorPool,
			scoresChangesFeedWriter: scoresChangesFeedWriter,
		}
		eventloop.execute()

		assert.Equal(t, int32(1), signallingConnector.executeCount.Load())
		assert.Equal(t, int32(ConnectorPoolSize-1), connector.executeCount.Load())
		scoresChangesFeedWriter.AssertExpectations(t)
	})
}
