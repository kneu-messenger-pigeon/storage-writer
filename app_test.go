package main

import (
	"bytes"
	"errors"
	"fmt"
	victoriaMetricsInit "github.com/kneu-messenger-pigeon/victoria-metrics-init"
	"github.com/stretchr/testify/assert"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestRunApp(t *testing.T) {
	t.Run("Run with mock config", func(t *testing.T) {
		// Create and start mock Kafka server
		mockServer := NewMockKafkaServer(t)
		defer mockServer.Close()

		_ = os.Setenv("KAFKA_HOST", MOCK_KAFKA_SERVER_ADDR)
		_ = os.Setenv("REDIS_DSN", expectedConfig.redisDsn)
		_ = os.Setenv("KAFKA_TIMEOUT", strconv.Itoa(int(expectedConfig.kafkaTimeout.Seconds())))

		// runApp writes to out from every connector goroutine, so out must be safe for concurrent use.
		out := newSyncBuffer()

		appDone := make(chan error, 1)
		go func() {
			appDone <- runApp(out)
		}()

		// Every connector prints "connector started" once. They are started by EventLoop.execute
		// after it subscribes to SIGINT, so once all of them are printed the signal is safe to send.
		startTimeout := time.After(time.Second * 30)
		for strings.Count(out.String(), "connector started") < ConnectorPoolSize {
			select {
			case <-out.written:
			case err := <-appDone:
				t.Fatalf("runApp returned before all connectors started (err: %v), output:\n%s", err, out.String())
			case <-startTimeout:
				t.Fatalf("connectors are not started, output:\n%s", out.String())
			}
		}

		_ = syscall.Kill(syscall.Getpid(), syscall.SIGINT)

		var appErr error
		select {
		case appErr = <-appDone:
		case <-time.After(time.Second * 30):
			t.Fatalf("runApp has not returned after SIGINT, output:\n%s", out.String())
		}

		assert.NoError(t, appErr)

		outputString := out.String()
		fmt.Println(outputString)

		assert.Contains(t, outputString, "*main.KafkaToRedisMetaEventsConnector connector started")
		assert.Contains(t, outputString, "*main.LessonWriter connector started")
		assert.Contains(t, outputString, "*main.DisciplineWriter connector started")
		assert.Contains(t, outputString, "*main.ScoreWriter connector started")
		assert.Equal(t, 2, strings.Count(outputString, "*main.LessonWriter connector started"))
		assert.Equal(t, 2, strings.Count(outputString, "*main.ScoreWriter connector started"))

		assert.Equal(t, "storage-writer", victoriaMetricsInit.LastInstance)
	})

	t.Run("Run with wrong env file", func(t *testing.T) {
		previousWd, err := os.Getwd()
		assert.NoErrorf(t, err, "Failed to get working dir: %s", err)
		tmpDir := os.TempDir() + "/secondary-db-watcher-run-dir"
		tmpEnvFilepath := tmpDir + "/.env"

		defer func() {
			_ = os.Chdir(previousWd)
			_ = os.Remove(tmpEnvFilepath)
			_ = os.Remove(tmpDir)
		}()

		if _, err := os.Stat(tmpDir); errors.Is(err, os.ErrNotExist) {
			err := os.Mkdir(tmpDir, os.ModePerm)
			assert.NoErrorf(t, err, "Failed to create tmp dir %s: %s", tmpDir, err)
		}
		if _, err := os.Stat(tmpEnvFilepath); errors.Is(err, os.ErrNotExist) {
			err := os.Mkdir(tmpEnvFilepath, os.ModePerm)
			assert.NoErrorf(t, err, "Failed to create tmp  %s/.env: %s", tmpDir, err)
		}

		err = os.Chdir(tmpDir)
		assert.NoErrorf(t, err, "Failed to change working dir: %s", err)

		var out bytes.Buffer
		err = runApp(&out)
		assert.Error(t, err, "Expected for error")
		assert.Containsf(
			t, err.Error(), "Error loading .env file",
			"Expected for Load config error, got: %s", err,
		)
	})

	t.Run("Run with wrong redis driver", func(t *testing.T) {
		_ = os.Setenv("REDIS_DSN", "//")
		defer os.Unsetenv("REDIS_DSN")

		var out bytes.Buffer
		err := runApp(&out)

		expectedError := errors.New("redis: invalid URL scheme: ")

		assert.Error(t, err, "Expected for error")
		assert.Equal(t, expectedError, err, "Expected for another error, got %s", err)
	})
}

func TestHandleExitError(t *testing.T) {
	t.Run("Handle exit error", func(t *testing.T) {
		var actualExitCode int
		var out bytes.Buffer

		testCases := map[error]int{
			errors.New("dummy error"): ExitCodeMainError,
			nil:                       0,
		}

		for err, expectedCode := range testCases {
			out.Reset()
			actualExitCode = handleExitError(&out, err)

			assert.Equalf(
				t, expectedCode, actualExitCode,
				"Expect handleExitError(%v) = %d, actual: %d",
				err, expectedCode, actualExitCode,
			)
			if err == nil {
				assert.Empty(t, out.String(), "Error is not empty")
			} else {
				assert.Contains(t, out.String(), err.Error(), "error output hasn't error description")
			}
		}
	})
}

// syncBuffer is a bytes.Buffer that is safe for concurrent use.
// written receives a value after each Write, so a reader can wait for new output without polling.
type syncBuffer struct {
	mutex   sync.Mutex
	buffer  bytes.Buffer
	written chan struct{}
}

func newSyncBuffer() *syncBuffer {
	return &syncBuffer{written: make(chan struct{}, 1)}
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	n, err := b.buffer.Write(p)
	select {
	case b.written <- struct{}{}:
	default:
	}

	return n, err
}

func (b *syncBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.buffer.String()
}
