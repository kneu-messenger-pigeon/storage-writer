package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/kneu-messenger-pigeon/events"
	"github.com/kneu-messenger-pigeon/events/mocks"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"testing"
	"time"
)

func TestScoresChangesFeedWriterAddToQueue(t *testing.T) {
	t.Run("sourceRealtime", func(t *testing.T) {
		scoreEvent := events.ScoreEvent{
			ScoreSource: events.Realtime,
		}

		lessonExistChecker := NewMockLessonExistCheckerInterface(t)
		lessonExistChecker.On(
			"Exists",
			scoreEvent.Year, scoreEvent.Semester,
			scoreEvent.DisciplineId, scoreEvent.LessonId,
		).Return(true)

		scoresChangesFeedWriter := ScoresChangesFeedWriter{
			lessonExistChecker: lessonExistChecker,
		}
		// the counter is a package-level metric: check the increment, not the absolute value (go test -count > 1)
		countBefore := realtimeScoresChangesCount.Get()
		scoresChangesFeedWriter.addToQueue(scoreEvent, events.ScoreValue{})

		assert.Equal(t, 1, len(scoresChangesFeedWriter.readyQueue.queue))
		assert.Equal(t, countBefore+1, realtimeScoresChangesCount.Get())
	})

	t.Run("sourceSecondary", func(t *testing.T) {
		scoreEvent := events.ScoreEvent{
			ScoreSource: events.Secondary,
		}

		lessonExistChecker := NewMockLessonExistCheckerInterface(t)
		lessonExistChecker.On(
			"Exists",
			scoreEvent.Year, scoreEvent.Semester,
			scoreEvent.DisciplineId, scoreEvent.LessonId,
		).Return(true)

		scoresChangesFeedWriter := ScoresChangesFeedWriter{
			lessonExistChecker: lessonExistChecker,
		}
		// the counter is a package-level metric: check the increment, not the absolute value (go test -count > 1)
		countBefore := secondaryScoresChangesCount.Get()
		scoresChangesFeedWriter.addToQueue(scoreEvent, events.ScoreValue{})

		assert.Equal(t, 1, len(scoresChangesFeedWriter.readyQueue.queue))
		assert.Equal(t, countBefore+1, secondaryScoresChangesCount.Get())
	})
}

func TestScoresChangesFeedWriter(t *testing.T) {
	matchContext := mock.MatchedBy(func(ctx context.Context) bool { return true })

	testWriteFeed := func(t *testing.T, withWaiting bool) {
		out := &bytes.Buffer{}

		expectedEvent := events.ScoreChangedEvent{
			ScoreEvent: events.ScoreEvent{
				Id:           112233,
				StudentId:    123,
				LessonId:     150,
				LessonPart:   1,
				DisciplineId: 234,
				Year:         2028,
				Semester:     1,
				ScoreSource:  events.Realtime,
				ScoreValue: events.ScoreValue{
					Value:     2.5,
					IsAbsent:  false,
					IsDeleted: false,
				},
				UpdatedAt: time.Date(2028, time.Month(11), 18, 14, 30, 40, 0, time.Local),
				SyncedAt:  time.Date(2028, time.Month(11), 18, 14, 35, 13, 0, time.Local),
			},
			Previous: events.ScoreValue{
				Value:     0,
				IsAbsent:  false,
				IsDeleted: true,
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		receivedEvents := make(chan events.ScoreChangedEvent, 5)

		expectedEventMessage := func(message kafka.Message) bool {
			assert.Equal(t, events.ScoreChangedEventName, events.GetEventName(message.Key))

			var actualEvent events.ScoreChangedEvent
			_ = json.Unmarshal(message.Value, &actualEvent)
			receivedEvents <- actualEvent
			return true
		}

		writer := mocks.NewWriterInterface(t)
		writer.On("WriteMessages", matchContext, mock.MatchedBy(expectedEventMessage)).Return(nil)

		lessonExistChecker := NewMockLessonExistCheckerInterface(t)
		lessonExistChecker.On(
			"Exists",
			expectedEvent.Year, expectedEvent.Semester,
			expectedEvent.DisciplineId, expectedEvent.LessonId,
		).Return(true)

		// should not be written to Kafka while the writer is running: its lesson does not exist
		notExistsLessonScoreEvent := events.ScoreEvent{
			LessonId:  112233,
			UpdatedAt: time.Date(2024, time.Month(3), 5, 14, 30, 40, 0, time.Local),
			SyncedAt:  time.Now().UTC(),
		}

		// receives a value when the lesson of notExistsLessonScoreEvent is checked (if the previous one is consumed)
		notExistsLessonChecked := make(chan struct{}, 1)
		if withWaiting {
			lessonExistChecker.On(
				"Exists",
				notExistsLessonScoreEvent.Year, notExistsLessonScoreEvent.Semester,
				notExistsLessonScoreEvent.DisciplineId, notExistsLessonScoreEvent.LessonId,
			).Return(func(year int, semester uint8, disciplineId uint, lessonId uint) bool {
				select {
				case notExistsLessonChecked <- struct{}{}:
				default:
				}
				return false
			})
		}

		scoresChangesFeedWriter := NewScoresChangesFeedWriter(out, writer, lessonExistChecker)
		scoresChangesFeedWriter.checkInterval = time.Millisecond * 10

		executeDone := make(chan struct{})
		go func() {
			scoresChangesFeedWriter.execute(ctx)
			close(executeDone)
		}()

		scoresChangesFeedWriter.addToQueue(expectedEvent.ScoreEvent, expectedEvent.Previous)
		if withWaiting {
			scoresChangesFeedWriter.addToQueue(notExistsLessonScoreEvent, events.ScoreValue{})
		}

		// Timeouts only guard against a hang: every wait below is for an event that must happen.
		timeout := time.After(time.Second * 10)

		// the ready event is written by a periodic check, while the writer is running
		var firstReceivedEvent events.ScoreChangedEvent
		select {
		case <-timeout:
			t.Fatal("timeout waiting for the first event")
		case firstReceivedEvent = <-receivedEvents:
		}
		assert.Equal(t, expectedEvent, firstReceivedEvent)

		if withWaiting {
			// drop the signal of the check made by addToQueue, then wait for a periodic check that started
			// after the first event was received, so the iteration that wrote it has completed
			<-notExistsLessonChecked
			select {
			case <-timeout:
				t.Fatal("timeout waiting for a periodic check of the waiting event")
			case <-notExistsLessonChecked:
			}

			assert.Equal(t, 1, lockedQueueLen(&scoresChangesFeedWriter.waitingQueue))
			assert.Equal(t, 0, lockedQueueLen(&scoresChangesFeedWriter.readyQueue))
			writer.AssertNumberOfCalls(t, "WriteMessages", 1)
		}

		// stopping the writer flushes the waiting event even though its lesson still does not exist
		cancel()
		select {
		case <-timeout:
			t.Fatal("timeout waiting for the writer to stop")
		case <-executeDone:
		}

		expectedCalls := 1
		if withWaiting {
			expectedCalls = 2

			var secondReceivedEvent events.ScoreChangedEvent
			select {
			case secondReceivedEvent = <-receivedEvents:
			default:
				t.Fatal("the waiting event is not written on stop")
			}
			assert.Equal(t, notExistsLessonScoreEvent, secondReceivedEvent.ScoreEvent)
		}

		assert.Empty(t, receivedEvents)
		assert.Empty(t, scoresChangesFeedWriter.waitingQueue.queue)
		assert.Empty(t, scoresChangesFeedWriter.readyQueue.queue)
		writer.AssertNumberOfCalls(t, "WriteMessages", expectedCalls)
	}

	t.Run("writeFeed-without-waiting", func(t *testing.T) {
		testWriteFeed(t, false)
	})

	t.Run("writeFeed-with-waiting", func(t *testing.T) {
		testWriteFeed(t, true)
	})

	t.Run("writeFeed - error write to Kafka", func(t *testing.T) {
		expectedError := errors.New("expected error")
		expectedEvent := events.ScoreChangedEvent{
			ScoreEvent: events.ScoreEvent{
				Id:           112233,
				StudentId:    123,
				LessonId:     150,
				LessonPart:   1,
				DisciplineId: 234,
				Year:         2028,
				Semester:     1,
				ScoreValue: events.ScoreValue{
					Value:     2.5,
					IsAbsent:  false,
					IsDeleted: false,
				},
				UpdatedAt: time.Date(2028, time.Month(11), 18, 14, 30, 40, 0, time.Local),
				SyncedAt:  time.Date(2028, time.Month(11), 18, 14, 35, 13, 0, time.Local),
			},
			Previous: events.ScoreValue{
				Value:     0,
				IsAbsent:  false,
				IsDeleted: true,
			},
		}

		out := &bytes.Buffer{}
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*10)
		var savedQueue []*events.ScoreChangedEvent

		lessonExistChecker := NewMockLessonExistCheckerInterface(t)
		lessonExistChecker.On(
			"Exists",
			expectedEvent.Year, expectedEvent.Semester,
			expectedEvent.DisciplineId, expectedEvent.LessonId,
		).Return(true)

		writer := mocks.NewWriterInterface(t)
		scoresChangesFeedWriter := NewScoresChangesFeedWriter(out, writer, lessonExistChecker)
		scoresChangesFeedWriter.checkInterval = time.Millisecond * 300

		expectedEventMessage := func(message kafka.Message) bool {
			if ctx.Err() != nil {
				savedQueue = make([]*events.ScoreChangedEvent, len(scoresChangesFeedWriter.readyQueue.queue))
				copy(savedQueue, scoresChangesFeedWriter.readyQueue.queue)
				scoresChangesFeedWriter.readyQueue.queue = make([]*events.ScoreChangedEvent, 0)
			}

			cancel()
			var actualEvent events.ScoreChangedEvent

			_ = json.Unmarshal(message.Value, &actualEvent)

			return assert.Equal(t, events.ScoreChangedEventName, events.GetEventName(actualEvent.GetMessageKey())) &&
				assert.Equal(t, expectedEvent, actualEvent)
		}
		writer.On("WriteMessages", matchContext, mock.MatchedBy(expectedEventMessage)).Return(expectedError)

		scoresChangesFeedWriter.addToQueue(expectedEvent.ScoreEvent, expectedEvent.Previous)
		scoresChangesFeedWriter.execute(ctx)
		<-ctx.Done()

		assert.Equal(t, 1, len(savedQueue))
		assert.Equal(t, expectedEvent, *savedQueue[0])
	})
}

// lockedQueueLen reads the queue length under its lock, for use while ScoresChangesFeedWriter.execute is running.
func lockedQueueLen(queue *eventQueueMutex) int {
	queue.mutex.Lock()
	defer queue.mutex.Unlock()

	return len(queue.queue)
}
