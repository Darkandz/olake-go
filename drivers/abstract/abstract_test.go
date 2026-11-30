package abstract

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cleanupResult panics under the real handleWriterCleanup defer. An empty set of CDC writers is the no-op
// case of the switch, leaving the recovered panic as the only error; nil takes the default branch,
// so the close half of the function contributes "unsupported writer type" on top of it.
func cleanupResult(prior error, r any, threadID string, writer any) error {
	err := prior
	func() {
		defer handleWriterCleanup(context.Background(), func() {}, &err, writer, threadID, nil, nil)
		panic(r)
	}()
	return err
}

// writerArg picks the switch case a test wants: nil for the default branch, otherwise CDC writers
// with an empty map, which closes nothing.
func writerArg(nilWriter bool) any {
	if nilWriter {
		return nil
	}
	return cdcWriters{writers: map[string]*destination.WriterThread{}, closeLimit: 1}
}

func networkReset() error {
	return fmt.Errorf("read failed: %w", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET})
}

func TestHandleWriterCleanupClassification(t *testing.T) {
	classifiedPrior := errs.Precondition(errs.CDCPositionLost, "mssql.lsn_lost", errors.New("lsn gone"))

	testCases := []struct {
		name              string
		prior             error
		panicValue        any
		threadID          string
		expectedCategory  errs.Category
		expectedBy        string
		expectedCode      string
		expectedType      string
		expectedComponent string
		nilWriter         bool // takes the default branch, so closeErr wraps the panic
	}{
		// the panic is the only evidence, so it is classified at the raise site
		{
			name:              "no prior error",
			panicValue:        "assignment to entry in nil map",
			expectedCategory:  errs.InternalError,
			expectedBy:        errs.ClassifiedByPrecondition,
			expectedCode:      codeWriterPanicRecovered,
			expectedComponent: "sync",
		},
		// a runtime panic carries an error value rather than a string
		{
			name:              "runtime error value",
			panicValue:        errors.New("runtime error: index out of range"),
			expectedCategory:  errs.InternalError,
			expectedBy:        errs.ClassifiedByPrecondition,
			expectedCode:      codeWriterPanicRecovered,
			expectedComponent: "sync",
		},
		// thread[id] is wrapped after classification; From must still find the panic
		{
			name:              "thread wrap still classifies the panic",
			panicValue:        "boom",
			threadID:          "public.users_abc",
			expectedCategory:  errs.InternalError,
			expectedBy:        errs.ClassifiedByPrecondition,
			expectedCode:      codeWriterPanicRecovered,
			expectedComponent: "sync",
		},
		// a classified prior error is the cause; the panic may be a consequence of it
		{
			name:              "classified prior error keeps its category",
			prior:             classifiedPrior,
			panicValue:        "boom",
			expectedCategory:  errs.CDCPositionLost,
			expectedBy:        errs.ClassifiedByPrecondition,
			expectedCode:      "mssql.lsn_lost",
			expectedComponent: "mssql",
		},
		// the %w wrap is what keeps an unclassified prior reachable by the shared rules
		{
			name:             "stdlib prior error still reaches the shared rules",
			prior:            networkReset(),
			panicValue:       "boom",
			expectedCategory: errs.NetworkUnreachable,
			expectedBy:       errs.ClassifiedByStdlib,
			expectedCode:     "connection_reset",
		},
		// a cancellation is not a bug; wrapping a panic must not reclassify it as internal_error
		{
			name:             "canceled prior is not an internal error",
			prior:            context.Canceled,
			panicValue:       "boom",
			expectedCategory: errs.Canceled,
			expectedBy:       errs.ClassifiedByStdlib,
		},
		// Join is a tree; the classified branch must still win after the panic wrap
		{
			name:              "join prior, classified branch wins",
			prior:             errors.Join(errors.New("noise"), classifiedPrior),
			panicValue:        "boom",
			expectedCategory:  errs.CDCPositionLost,
			expectedBy:        errs.ClassifiedByPrecondition,
			expectedCode:      "mssql.lsn_lost",
			expectedComponent: "mssql",
		},
		// an unclassifiable prior leaves the concrete type as the only remaining clue
		{
			name:             "unclassifiable prior error",
			prior:            errors.New("something opaque"),
			panicValue:       "boom",
			expectedCategory: errs.Unclassified,
			expectedBy:       errs.ClassifiedByDefault,
			expectedType:     "*errors.errorString",
		},
		// a close failure wraps the panic with %w, so the panic must stay the classification
		{
			name:              "close error does not bury the panic",
			panicValue:        "boom",
			nilWriter:         true,
			expectedCategory:  errs.InternalError,
			expectedBy:        errs.ClassifiedByPrecondition,
			expectedCode:      codeWriterPanicRecovered,
			expectedComponent: "sync",
		},
		// and it must not bury a prior cause that outranks the panic either
		{
			name:              "close error does not bury a classified prior",
			prior:             classifiedPrior,
			panicValue:        "boom",
			nilWriter:         true,
			expectedCategory:  errs.CDCPositionLost,
			expectedBy:        errs.ClassifiedByPrecondition,
			expectedCode:      "mssql.lsn_lost",
			expectedComponent: "mssql",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := cleanupResult(tc.prior, tc.panicValue, tc.threadID, writerArg(tc.nilWriter))
			require.Error(t, err)

			got := errs.From(errs.Classify(err))
			assert.Equal(t, tc.expectedCategory, got.Category, "category")
			assert.Equal(t, tc.expectedBy, got.ClassifiedBy, "classified_by")
			assert.Equal(t, tc.expectedCode, got.Code, "code")
			assert.Equal(t, tc.expectedType, got.ErrorType, "error_type")
			assert.Equal(t, tc.expectedComponent, got.Component, "component")
		})
	}
}

func TestHandleWriterCleanupMessage(t *testing.T) {
	testCases := []struct {
		name       string
		prior      error
		panicValue any
		threadID   string
		contains   []string
		asOpError  bool
		nilWriter  bool
	}{
		// classification must not rewrite the panic text an operator reads
		{
			name:       "panic text is unchanged",
			panicValue: "nil map write",
			contains:   []string{"panic recovered: nil map write"},
		},
		// the prior error stays in the chain and in the message
		{
			name:       "prior error stays reachable",
			prior:      networkReset(),
			panicValue: "boom",
			contains:   []string{"panic recovered: boom", "read failed"},
			asOpError:  true,
		},
		// the thread prefix is added without flattening the chain
		{
			name:       "thread wrap is visible and unwraps",
			prior:      networkReset(),
			panicValue: "boom",
			threadID:   "public.users_abc",
			contains:   []string{"thread[public.users_abc]", "panic recovered: boom", "read failed"},
			asOpError:  true,
		},
		// the close half of the function: a writer it cannot close is reported alongside the panic
		{
			name:       "close error is reported with the panic",
			panicValue: "boom",
			nilWriter:  true,
			contains:   []string{"unsupported writer type", "prev error:", "panic recovered: boom"},
		},
		// and it still sits inside the thread prefix, with the prior error left reachable
		{
			name:       "close error keeps the thread prefix and the chain",
			prior:      networkReset(),
			panicValue: "boom",
			threadID:   "public.users_abc",
			nilWriter:  true,
			contains:   []string{"thread[public.users_abc]", "unsupported writer type", "prev error:", "read failed"},
			asOpError:  true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := cleanupResult(tc.prior, tc.panicValue, tc.threadID, writerArg(tc.nilWriter))
			require.Error(t, err)

			for _, fragment := range tc.contains {
				assert.Contains(t, err.Error(), fragment)
			}
			if tc.asOpError {
				assert.True(t, errors.As(err, new(*net.OpError)), "the chain must not be flattened")
			}
		})
	}
}

func TestGenerateThreadID(t *testing.T) {
	testCases := []struct {
		name     string
		streamID string
		hash     string
		exact    string
		prefix   string
	}{
		// a supplied hash is used as the suffix, so retries of the same chunk are stable
		{
			name:     "hash is the suffix",
			streamID: "public.users",
			hash:     "chunk1",
			exact:    "public.users_chunk1",
		},
		// an empty stream id still joins with an underscore
		{
			name:     "empty stream id",
			streamID: "",
			hash:     "chunk1",
			exact:    "_chunk1",
		},
		// no hash: a ULID is generated; only the stream prefix is stable
		{
			name:     "empty hash uses a generated suffix",
			streamID: "public.users",
			prefix:   "public.users_",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := generateThreadID(tc.streamID, tc.hash)
			if tc.exact != "" {
				assert.Equal(t, tc.exact, got)
				return
			}
			assert.True(t, len(got) > len(tc.prefix), "generated suffix must be non-empty")
			assert.Equal(t, tc.prefix, got[:len(tc.prefix)])
		})
	}

	// two calls without a hash must not collide; the ULID is the uniqueness
	first := generateThreadID("public.users", "")
	second := generateThreadID("public.users", "")
	assert.NotEqual(t, first, second)
}

func TestSupportsCdcColumn(t *testing.T) {
	testCases := []struct {
		name         string
		driverType   string
		cdcSupported bool
		expected     bool
	}{
		// a cdc-capable relational driver adds the olake cdc timestamp column
		{name: "postgres with cdc", driverType: "postgres", cdcSupported: true, expected: true},
		// kafka has no cdc timestamp column even when cdc is on
		{name: "kafka with cdc", driverType: string(constants.Kafka), cdcSupported: true, expected: false},
		// cdc off means the column is not added
		{name: "postgres without cdc", driverType: "postgres", cdcSupported: false, expected: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver := NewAbstractDriver(context.Background(), stubDriver{
				typ:          tc.driverType,
				cdcSupported: tc.cdcSupported,
			})
			assert.Equal(t, tc.expected, driver.supportsCdcColumn())
		})
	}
}

func TestReadCDCNotConfigured(t *testing.T) {
	testCases := []struct {
		name             string
		driverType       string
		cdcSupported     bool
		cdcStreams       int
		expectedErr      bool
		expectedCategory errs.Category
		expectedCode     string
	}{
		// no cdc streams: the cdc branch is skipped
		{name: "no cdc streams", driverType: "postgres", cdcStreams: 0},
		// cdc selected but the source has no cdc config
		{
			name:             "cdc selected without config",
			driverType:       "postgres",
			cdcStreams:       1,
			expectedErr:      true,
			expectedCategory: errs.CDCPreconditionFailed,
			expectedCode:     "postgres.cdc_not_configured",
		},
		// the code prefix is the driver type, not a hardcoded postgres string
		{
			name:             "driver type is interpolated into the code",
			driverType:       "mysql",
			cdcStreams:       1,
			expectedErr:      true,
			expectedCategory: errs.CDCPreconditionFailed,
			expectedCode:     "mysql.cdc_not_configured",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver := NewAbstractDriver(context.Background(), stubDriver{typ: tc.driverType, cdcSupported: tc.cdcSupported})
			cdcStreams := make([]types.StreamInterface, tc.cdcStreams)

			err := driver.Read(context.Background(), nil, nil, cdcStreams, nil)
			if !tc.expectedErr {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)

			got := errs.From(errs.Classify(err))
			assert.Equal(t, tc.expectedCategory, got.Category, "category")
			assert.Equal(t, errs.ClassifiedByPrecondition, got.ClassifiedBy, "classified_by")
			assert.Equal(t, tc.expectedCode, got.Code, "code")
			assert.Equal(t, tc.driverType, got.Component, "component")
		})
	}
}

func TestDiscover(t *testing.T) {
	ctx := context.Background()
	networkErr := networkReset()

	testCases := []struct {
		name               string
		skipSchema         bool
		streamNamesErr     error
		expectedNilStreams bool
		expectedErr        bool
		expectedCategory   errs.Category
		expectedCode       string
	}{
		// skipSchema reuses the catalog schema and must not produce a new one
		{name: "skipSchema skips schema production", skipSchema: true, expectedNilStreams: true},
		// GetStreamNames still runs when skipSchema is set; a failure is not swallowed
		{
			name:             "skipSchema still reports a GetStreamNames failure",
			skipSchema:       true,
			streamNamesErr:   networkErr,
			expectedErr:      true,
			expectedCategory: errs.NetworkUnreachable,
			expectedCode:     "connection_reset",
		},
		// discover wraps GetStreamNames with %w so the cause stays classifiable
		{
			name:             "discover preserves a GetStreamNames cause",
			streamNamesErr:   networkErr,
			expectedErr:      true,
			expectedCategory: errs.NetworkUnreachable,
			expectedCode:     "connection_reset",
		},
		// a classified names error outranks the discover wrapper
		{
			name:             "discover preserves a classified names error",
			streamNamesErr:   errs.Precondition(errs.AuthFailed, "postgres.auth_failed", errors.New("bad password")),
			expectedErr:      true,
			expectedCategory: errs.AuthFailed,
			expectedCode:     "postgres.auth_failed",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver := NewAbstractDriver(ctx, stubDriver{typ: "postgres", streamNamesErr: tc.streamNamesErr})
			streams, err := driver.Discover(ctx, 0, tc.skipSchema)

			if tc.expectedErr {
				require.Error(t, err)
				assert.Nil(t, streams)

				got := errs.From(errs.Classify(err))
				assert.Equal(t, tc.expectedCategory, got.Category, "category")
				assert.Equal(t, tc.expectedCode, got.Code, "code")
				return
			}

			require.NoError(t, err)
			if tc.expectedNilStreams {
				assert.Nil(t, streams)
			}
		})
	}
}

// stubDriver is a DriverInterface that returns zero values except where a test sets a field.
type stubDriver struct {
	typ            string
	cdcSupported   bool
	streamNamesErr error
}

func (s stubDriver) GetConfigRef() Config { return nil }
func (s stubDriver) Spec() any            { return nil }
func (s stubDriver) Type() string         { return s.typ }
func (s stubDriver) Setup(context.Context) error {
	return nil
}
func (s stubDriver) SetupState(*types.State) {}
func (s stubDriver) MaxConnections() int     { return 0 }
func (s stubDriver) MaxRetries() int         { return 0 }
func (s stubDriver) GetStreamNames(context.Context) ([]types.StreamID, error) {
	return nil, s.streamNamesErr
}
func (s stubDriver) ProduceSchema(context.Context, types.StreamID) (*types.Stream, error) {
	return &types.Stream{}, nil
}
func (s stubDriver) GetOrSplitChunks(context.Context, *destination.WriterPool, types.StreamInterface) (*types.Set[types.Chunk], error) {
	return types.NewSet[types.Chunk](), nil
}
func (s stubDriver) ChunkIterator(context.Context, types.StreamInterface, types.Chunk, BackfillMsgFn) error {
	return nil
}
func (s stubDriver) FetchMaxCursorValues(context.Context, types.StreamInterface) (any, any, error) {
	return nil, nil, nil
}
func (s stubDriver) StreamIncrementalChanges(context.Context, types.StreamInterface, BackfillMsgFn) error {
	return nil
}
func (s stubDriver) CDCSupported() bool { return s.cdcSupported }
func (s stubDriver) ChangeStreamConfig() (bool, bool, bool) {
	return false, false, false
}
func (s stubDriver) PreCDC(context.Context, []types.StreamInterface) error { return nil }
func (s stubDriver) StreamChanges(context.Context, int, map[string]any, CDCMsgFn) (any, error) {
	// the real drivers return a metadata state here; a stub that streams nothing has none
	return nil, nil //nolint:nilnil // no metadata state to report
}
func (s stubDriver) PostCDC(context.Context, int) error { return nil }

// discoverStreams are the streams stubSampler lists, all in one namespace.
var discoverStreams = []types.StreamID{{Namespace: "db", Name: "a"}, {Namespace: "db", Name: "b"}, {Namespace: "db", Name: "c"}}

// stubSampler is a sampling driver: each successful ProduceSampledSchema call returns a stream
// whose only sampled column names the bucket, so a test can tell which bucket a stream ended at.
type stubSampler struct {
	stubDriver
	streams []types.StreamID
	// sample decides one call's outcome; nil samples every bucket successfully
	sample func(ctx context.Context, streamID types.StreamID, limit int) error

	mu       sync.Mutex
	calls    []int            // limits in the order the calls started
	byStream map[string][]int // limits each stream was sampled with
}

func newStubSampler(streams []types.StreamID, sample func(context.Context, types.StreamID, int) error) *stubSampler {
	return &stubSampler{
		stubDriver: stubDriver{typ: "mongodb"},
		streams:    streams,
		sample:     sample,
		byStream:   make(map[string][]int),
	}
}

func (s *stubSampler) GetStreamNames(context.Context) ([]types.StreamID, error) {
	return s.streams, nil
}

// MaxRetries is 1 because RetryOnBackoff never calls a function given 0 attempts.
func (s *stubSampler) MaxRetries() int { return 1 }

func (s *stubSampler) ProduceSampledSchema(ctx context.Context, streamID types.StreamID, limit int) (*types.Stream, error) {
	s.mu.Lock()
	s.calls = append(s.calls, limit)
	s.byStream[streamID.Name] = append(s.byStream[streamID.Name], limit)
	s.mu.Unlock()

	if s.sample != nil {
		if err := s.sample(ctx, streamID, limit); err != nil {
			return nil, err
		}
	}
	stream := types.NewStream(streamID.Name, streamID.Namespace, nil)
	stream.UpsertField(bucketColumn(limit), types.String, true, false)
	return stream, nil
}

func bucketColumn(limit int) string {
	return fmt.Sprintf("col_%d", limit)
}

// sampledColumns maps each discovered stream to the bucket columns in its schema.
func sampledColumns(streams []*types.Stream) map[string][]string {
	columns := make(map[string][]string, len(streams))
	for _, stream := range streams {
		var buckets []string
		for _, column := range stream.Schema.ColumnNames() {
			if strings.HasPrefix(column, "col_") {
				buckets = append(buckets, column)
			}
		}
		columns[stream.Name] = buckets
	}
	return columns
}

// waitForTimeout blocks a sample until the discover timeout, the way a slow source does.
func waitForTimeout(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestDiscoverSampledBuckets(t *testing.T) {
	first, second, last := DiscoverSampleBuckets[0], DiscoverSampleBuckets[1], DiscoverSampleBuckets[len(DiscoverSampleBuckets)-1]

	testCases := []struct {
		name   string
		sample func(ctx context.Context, streamID types.StreamID, limit int) error
		// expectedColumns is each returned stream's bucket columns
		expectedColumns  map[string][]string
		expectedCalls    map[string][]int
		expectedErr      bool
		expectedDeadline bool
	}{
		// a discover that finishes in time ends every stream at the last bucket, same as before buckets
		{
			name:            "all buckets complete within the timeout",
			expectedColumns: map[string][]string{"a": {bucketColumn(last)}, "b": {bucketColumn(last)}, "c": {bucketColumn(last)}},
			expectedCalls:   map[string][]int{"a": DiscoverSampleBuckets, "b": DiscoverSampleBuckets, "c": DiscoverSampleBuckets},
		},
		// each bucket replaces the previous one, so an interrupted bucket leaves the previous schema
		{
			name: "timeout during the second bucket keeps the first bucket",
			sample: func(ctx context.Context, _ types.StreamID, limit int) error {
				if limit == second {
					return waitForTimeout(ctx)
				}
				return nil
			},
			expectedColumns: map[string][]string{"a": {bucketColumn(first)}, "b": {bucketColumn(first)}, "c": {bucketColumn(first)}},
		},
		// streams that finish the interrupted bucket keep it; the rest keep the bucket before
		{
			name: "streams that finish the interrupted bucket keep it",
			sample: func(ctx context.Context, streamID types.StreamID, limit int) error {
				if limit == second && streamID.Name == "a" {
					return nil
				}
				if limit != first {
					return waitForTimeout(ctx)
				}
				return nil
			},
			expectedColumns: map[string][]string{"a": {bucketColumn(second)}, "b": {bucketColumn(first)}, "c": {bucketColumn(first)}},
		},
		// a stream that never completed the first bucket has no schema; returning the others would drop
		// it from a merged catalog, so the timeout stays an error even though a and b finished
		{
			name: "timeout during the first bucket fails even when some streams finished it",
			sample: func(ctx context.Context, streamID types.StreamID, _ int) error {
				if streamID.Name == "c" {
					return waitForTimeout(ctx)
				}
				return nil
			},
			expectedErr:      true,
			expectedDeadline: true,
		},
		// with nothing to return, the timeout stays an error
		{
			name: "timeout before any stream completes the first bucket fails",
			sample: func(ctx context.Context, _ types.StreamID, _ int) error {
				return waitForTimeout(ctx)
			},
			expectedErr:      true,
			expectedDeadline: true,
		},
		// a sample cut short by the timeout without an error (Kafka's poll deadline) is not trusted
		{
			name: "sample returned after the timeout does not replace the previous bucket",
			sample: func(ctx context.Context, _ types.StreamID, limit int) error {
				if limit == second {
					<-ctx.Done()
				}
				return nil
			},
			expectedColumns: map[string][]string{"a": {bucketColumn(first)}, "b": {bucketColumn(first)}, "c": {bucketColumn(first)}},
		},
		// errors other than the discover timeout still fail discover
		{
			name: "source error in a later bucket fails discover",
			sample: func(_ context.Context, streamID types.StreamID, limit int) error {
				if limit == second && streamID.Name == "b" {
					return errors.New("not authorized")
				}
				return nil
			},
			expectedErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// the timeout only matters to cases that block; the rest finish well before it
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			sampler := newStubSampler(discoverStreams, tc.sample)
			streams, err := NewAbstractDriver(context.Background(), sampler).Discover(ctx, 10, false)

			if tc.expectedErr {
				require.Error(t, err)
				assert.Nil(t, streams)
				assert.Equal(t, tc.expectedDeadline, errors.Is(err, context.DeadlineExceeded), "deadline error")
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.expectedColumns, sampledColumns(streams))
			if tc.expectedCalls != nil {
				assert.Equal(t, tc.expectedCalls, sampler.byStream)
			}
		})
	}
}

// Every stream finishes a bucket before any stream starts the next one.
func TestDiscoverSampledBucketsRunBreadthFirst(t *testing.T) {
	streams := make([]types.StreamID, 20)
	for i := range streams {
		streams[i] = types.StreamID{Namespace: "db", Name: fmt.Sprintf("s%d", i)}
	}
	sampler := newStubSampler(streams, func(_ context.Context, _ types.StreamID, _ int) error {
		time.Sleep(time.Millisecond) // let calls of one bucket overlap
		return nil
	})

	discovered, err := NewAbstractDriver(context.Background(), sampler).Discover(context.Background(), 4, false)

	require.NoError(t, err)
	assert.Len(t, discovered, len(streams))
	assert.Len(t, sampler.calls, len(streams)*len(DiscoverSampleBuckets))
	assert.True(t, slices.IsSorted(sampler.calls), "a bucket started before the previous bucket finished: %v", sampler.calls)
}

// A canceled parent context (a signal, or sync --discover-schema) is not the discover timeout:
// discover fails instead of returning the streams sampled so far.
func TestDiscoverSampledBucketsCanceledParentFails(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sampler := newStubSampler(discoverStreams, func(ctx context.Context, _ types.StreamID, limit int) error {
		if limit == DiscoverSampleBuckets[1] {
			cancel()
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})

	streams, err := NewAbstractDriver(context.Background(), sampler).Discover(ctx, 10, false)

	require.Error(t, err)
	assert.Nil(t, streams)
	assert.ErrorIs(t, err, context.Canceled)
}

// A timeout that stops the first bucket before its samples are scheduled leaves streams without a
// schema and no sample error; discover fails instead of returning without them.
func TestDiscoverSampledBucketsUnscheduledFirstBucketFails(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	sampler := newStubSampler(discoverStreams, nil)
	streams, err := NewAbstractDriver(context.Background(), sampler).Discover(ctx, 10, false)

	require.Error(t, err)
	assert.Nil(t, streams)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Empty(t, sampler.calls, "no sample should have been scheduled")
}

// endedCtx reports an error once end is called but never closes Done, so the contexts derived from it
// never cancel: a test can end discover's context exactly between two buckets, after the running
// samples have succeeded.
type endedCtx struct {
	context.Context
	err atomic.Pointer[error]
}

func (c *endedCtx) end(err error) { c.err.Store(&err) }

func (c *endedCtx) Err() error {
	if err := c.err.Load(); err != nil {
		return *err
	}
	return nil
}

// A context that ends between buckets schedules nothing in the next bucket, so no sample fails to
// report it: the discover timeout keeps the completed bucket, any other end still fails discover.
func TestDiscoverSampledBucketsContextEndsBetweenBuckets(t *testing.T) {
	first := DiscoverSampleBuckets[0]

	testCases := []struct {
		name        string
		endErr      error
		expectedErr bool
	}{
		{name: "timeout keeps the first bucket", endErr: context.DeadlineExceeded},
		{name: "canceled parent fails discover", endErr: context.Canceled, expectedErr: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &endedCtx{Context: context.Background()}
			sampler := newStubSampler(discoverStreams, func(_ context.Context, _ types.StreamID, limit int) error {
				if limit == first {
					ctx.end(tc.endErr)
				}
				return nil
			})

			streams, err := NewAbstractDriver(context.Background(), sampler).Discover(ctx, 10, false)

			assert.Equal(t, map[string][]int{"a": {first}, "b": {first}, "c": {first}}, sampler.byStream, "a bucket ran after the context ended")
			if tc.expectedErr {
				require.Error(t, err)
				assert.Nil(t, streams)
				assert.ErrorIs(t, err, tc.endErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, map[string][]string{"a": {bucketColumn(first)}, "b": {bucketColumn(first)}, "c": {bucketColumn(first)}}, sampledColumns(streams))
		})
	}
}

// testWriters builds n writers keyed s0..s<n-1>. closeWriters never touches a writer itself, so empty
// threads are enough when closeFn is faked.
func testWriters(n int) map[string]*destination.WriterThread {
	writers := make(map[string]*destination.WriterThread, n)
	for i := range n {
		writers[fmt.Sprintf("s%d", i)] = &destination.WriterThread{}
	}
	return writers
}

// concurrencyProbe records how many closes run at once; each close holds its slot for hold.
type concurrencyProbe struct {
	mu           sync.Mutex
	active, peak int
	closed       []string
}

func (p *concurrencyProbe) close(streamID string, hold time.Duration) {
	p.mu.Lock()
	p.active++
	p.peak = max(p.peak, p.active)
	p.mu.Unlock()

	time.Sleep(hold)

	p.mu.Lock()
	p.active--
	p.closed = append(p.closed, streamID)
	p.mu.Unlock()
}

func TestCloseWritersRespectsLimit(t *testing.T) {
	testCases := []struct {
		name         string
		writers      int
		limit        int
		expectedPeak int
	}{
		{name: "limit below 1 closes one at a time", writers: 4, limit: 0, expectedPeak: 1},
		{name: "limit 1 closes one at a time", writers: 4, limit: 1, expectedPeak: 1},
		{name: "limit caps concurrent closes", writers: 6, limit: 2, expectedPeak: 2},
		{name: "limit above writer count", writers: 3, limit: 8, expectedPeak: 3},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			probe := &concurrencyProbe{}
			err := closeWriters(testWriters(tc.writers), tc.limit, func(streamID string, _ *destination.WriterThread) error {
				probe.close(streamID, 50*time.Millisecond)
				return nil
			})

			require.NoError(t, err)
			assert.Len(t, probe.closed, tc.writers)
			assert.Equal(t, tc.expectedPeak, probe.peak)
		})
	}
}

// Every close must be in flight at the same time: each waits until all of them have started.
func TestCloseWritersOverlap(t *testing.T) {
	const n = 4
	var started sync.WaitGroup
	started.Add(n)
	allStarted := make(chan struct{})
	go func() {
		started.Wait()
		close(allStarted)
	}()

	err := closeWriters(testWriters(n), n, func(_ string, _ *destination.WriterThread) error {
		started.Done()
		select {
		case <-allStarted:
			return nil
		case <-time.After(5 * time.Second):
			return errors.New("closes did not overlap")
		}
	})
	require.NoError(t, err)
}

// A failed close (a failed destination commit) must not stop the other writers from closing.
func TestCloseWritersClosesAllAndJoinsErrors(t *testing.T) {
	errA := errors.New("commit failed for s1")
	errB := errors.New("commit failed for s3")
	failures := map[string]error{"s1": errA, "s3": errB}

	for _, limit := range []int{1, 3} {
		t.Run(fmt.Sprintf("limit %d", limit), func(t *testing.T) {
			writers := testWriters(5)
			writers["nil-writer"] = nil

			probe := &concurrencyProbe{}
			err := closeWriters(writers, limit, func(streamID string, w *destination.WriterThread) error {
				assert.NotNil(t, w, "nil writers are skipped")
				probe.close(streamID, time.Millisecond)
				return failures[streamID]
			})

			assert.ElementsMatch(t, []string{"s0", "s1", "s2", "s3", "s4"}, probe.closed)
			require.Error(t, err)
			assert.ErrorIs(t, err, errA)
			assert.ErrorIs(t, err, errB)
		})
	}
}

// A panicking close comes back as an internal error naming its stream instead of a re-raised panic,
// and the other writers still close.
func TestCloseWritersReturnsPanicAsError(t *testing.T) {
	probe := &concurrencyProbe{}
	var err error
	require.NotPanics(t, func() {
		err = closeWriters(testWriters(4), 2, func(streamID string, _ *destination.WriterThread) error {
			if streamID == "s2" {
				panic("boom")
			}
			probe.close(streamID, 10*time.Millisecond)
			return nil
		})
	})

	assert.ElementsMatch(t, []string{"s0", "s1", "s3"}, probe.closed)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "stream[s2]: panic recovered while closing writer: boom")
	got := errs.From(err)
	assert.Equal(t, errs.InternalError, got.Category)
	assert.Equal(t, codeWriterPanicRecovered, got.Code)
}

// closeTestDestination is a destination type registered only by the tests below, so they can build
// real WriterThreads through a WriterPool and run the real WriterThread.Close around a fake commit.
const closeTestDestination types.DestinationType = "abstract-close-test"

// closeRecorder is the fake destination's behavior and log, keyed by stream ID.
type closeRecorder struct {
	failures map[string]error // commit error returned by that stream's Close
	panics   map[string]any   // panic raised by that stream's Close
	// barrier, when set, holds every Close until all of them have started, so the closes are in
	// flight together when one of them fails
	barrier *sync.WaitGroup

	mu        sync.Mutex
	committed []string // Close called with a live context: the destination commits
	rolled    []string // Close called with a canceled context: nothing is committed
}

func (r *closeRecorder) close(ctx context.Context, streamID string) error {
	if r.barrier != nil {
		r.barrier.Done()
		allStarted := make(chan struct{})
		go func() {
			r.barrier.Wait()
			close(allStarted)
		}()
		select {
		case <-allStarted:
		case <-time.After(5 * time.Second):
			return errors.New("closes did not overlap")
		}
	}

	committed := ctx.Err() == nil
	r.mu.Lock()
	if committed {
		r.committed = append(r.committed, streamID)
	} else {
		r.rolled = append(r.rolled, streamID)
	}
	r.mu.Unlock()

	if p, ok := r.panics[streamID]; ok && committed {
		panic(p)
	}
	return r.failures[streamID]
}

// closeTestWriter is the fake destination: every call succeeds except Close, which the recorder drives.
type closeTestWriter struct {
	rec      *closeRecorder
	streamID string
}

func (w *closeTestWriter) Spec() any                   { return nil }
func (w *closeTestWriter) Type() string                { return string(closeTestDestination) }
func (w *closeTestWriter) Check(context.Context) error { return nil }
func (w *closeTestWriter) Write(context.Context, []types.RawRecord) error {
	return nil
}
func (w *closeTestWriter) Setup(_ context.Context, stream types.StreamInterface, _ any, _ *destination.Options) (any, *types.MetadataState, error) {
	w.streamID = stream.ID()
	return nil, nil, nil
}
func (w *closeTestWriter) FlattenAndCleanData(_ context.Context, records []types.RawRecord) (bool, []types.RawRecord, any, error) {
	return false, records, nil, nil
}
func (w *closeTestWriter) EvolveSchema(context.Context, any, any) (any, error) {
	return nil, nil //nolint:nilnil // the fake never evolves a schema
}
func (w *closeTestWriter) DropStreams(context.Context, []types.StreamInterface) error { return nil }
func (w *closeTestWriter) Close(ctx context.Context, _ any) error {
	return w.rec.close(ctx, w.streamID)
}

// newCloseTestPool registers the fake destination for the test and returns a pool over n streams.
func newCloseTestPool(ctx context.Context, t *testing.T, rec *closeRecorder, n int) (*destination.WriterPool, []types.StreamInterface) {
	t.Helper()
	destination.RegisteredWriters[closeTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return &closeTestWriter{rec: rec}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, closeTestDestination) })

	streams := make([]types.StreamInterface, n)
	for i := range n {
		streams[i] = types.NewStream(fmt.Sprintf("s%d", i), "db", nil).Wrap(0)
	}
	pool, err := destination.NewWriterPool(ctx, &types.WriterConfig{Type: closeTestDestination}, streams, 1000)
	require.NoError(t, err)
	return pool, streams
}

// newCloseTestWriters returns one real WriterThread per stream, keyed by stream ID as CDC keys them.
func newCloseTestWriters(ctx context.Context, t *testing.T, rec *closeRecorder, n int) (map[string]*destination.WriterThread, []string) {
	t.Helper()
	pool, streams := newCloseTestPool(ctx, t, rec, n)
	writers := make(map[string]*destination.WriterThread, n)
	ids := make([]string, n)
	for i, stream := range streams {
		w, _, err := pool.NewWriter(ctx, stream, destination.WithThreadID(stream.ID()))
		require.NoError(t, err)
		writers[stream.ID()] = w
		ids[i] = stream.ID()
	}
	return writers, ids
}

// runWriterCleanup runs handleWriterCleanup the way streamChanges defers it and reports the error
// it set and whether it canceled the shared context.
func runWriterCleanup(ctx context.Context, writers map[string]*destination.WriterThread, limit int, mtState any) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var canceled atomic.Bool
	var err error
	handleWriterCleanup(ctx, func() { canceled.Store(true); cancel() }, &err, cdcWriters{writers: writers, closeLimit: limit}, "", &mtState, nil)
	return canceled.Load(), err
}

// No writer threads (none created, or only nil entries): nothing to close, no error, and the context
// is left live, even with a metadata state to commit.
func TestHandleWriterCleanupNoWriters(t *testing.T) {
	for name, writers := range map[string]map[string]*destination.WriterThread{
		"empty map":        {},
		"only nil writers": {"db.s0": nil, "db.s1": nil},
	} {
		t.Run(name, func(t *testing.T) {
			canceled, err := runWriterCleanup(context.Background(), writers, 3, "lsn")

			require.NoError(t, err)
			assert.False(t, canceled, "nothing failed, so the context stays live")
		})
	}
}

// One of three commits fails: the other two still commit, the error is returned and the run's
// context is canceled so a deferred PostCDC skips the ack.
func TestHandleWriterCleanupOneOfThreeFails(t *testing.T) {
	ctx := context.Background()
	commitErr := errors.New("commit failed")
	rec := &closeRecorder{}
	writers, ids := newCloseTestWriters(ctx, t, rec, 3)
	rec.failures = map[string]error{ids[1]: commitErr}

	canceled, err := runWriterCleanup(ctx, writers, 3, "lsn")

	require.Error(t, err)
	assert.ErrorIs(t, err, commitErr)
	assert.True(t, canceled)
	assert.ElementsMatch(t, ids, rec.committed, "every writer reached its commit")
	assert.Empty(t, rec.rolled)
}

// A panicking commit comes back as an error: no panic leaves the cleanup, the other writers
// commit, and the context is canceled.
func TestHandleWriterCleanupClosePanicBecomesError(t *testing.T) {
	ctx := context.Background()
	rec := &closeRecorder{}
	writers, ids := newCloseTestWriters(ctx, t, rec, 3)
	rec.panics = map[string]any{ids[1]: "boom"}

	var (
		err      error
		canceled bool
	)
	require.NotPanics(t, func() { canceled, err = runWriterCleanup(ctx, writers, 3, "lsn") })

	require.Error(t, err)
	assert.Contains(t, err.Error(), fmt.Sprintf("stream[%s]: panic recovered while closing writer: boom", ids[1]))
	assert.Equal(t, codeWriterPanicRecovered, errs.From(err).Code)
	assert.True(t, canceled)
	assert.ElementsMatch(t, ids, rec.committed)
}

// A metadata failure aborts only its own writer: the closes running next to it still see a live
// context and commit, the failed writer rolls back, and the run is canceled afterwards.
func TestHandleWriterCleanupMetadataFailureIsScopedToItsWriter(t *testing.T) {
	ctx := context.Background()
	rec := &closeRecorder{barrier: &sync.WaitGroup{}}
	rec.barrier.Add(3)
	writers, ids := newCloseTestWriters(ctx, t, rec, 3)
	// a channel cannot be marshaled, so SetMetadataState fails for that stream only
	mtState := map[string]any{ids[0]: "lsn", ids[1]: make(chan int), ids[2]: "lsn"}

	canceled, err := runWriterCleanup(ctx, writers, 3, mtState)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to set metadata state")
	assert.True(t, canceled)
	assert.ElementsMatch(t, []string{ids[0], ids[2]}, rec.committed)
	assert.Equal(t, []string{ids[1]}, rec.rolled)
}

// ackingDriver streams nothing and acks in PostCDC unless the context is done, as Postgres does.
type ackingDriver struct {
	stubDriver
	state any

	mu    sync.Mutex
	acked bool
}

func (d *ackingDriver) MaxConnections() int { return 3 }
func (d *ackingDriver) StreamChanges(context.Context, int, map[string]any, CDCMsgFn) (any, error) {
	return d.state, nil
}
func (d *ackingDriver) PostCDC(ctx context.Context, _ int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	d.acked = true
	d.mu.Unlock()
	return nil
}

// Through streamChanges: the position is acked only when every table committed. A close that fails,
// panics or cannot build its metadata leaves the slot where it was.
func TestStreamChangesAcksOnlyWhenAllWritersCommit(t *testing.T) {
	testCases := []struct {
		name     string
		setup    func(rec *closeRecorder, ids []string)
		badState bool
		acked    bool
	}{
		{name: "all commit", setup: func(*closeRecorder, []string) {}, acked: true},
		{name: "one commit fails", setup: func(rec *closeRecorder, ids []string) {
			rec.failures = map[string]error{ids[1]: errors.New("commit failed")}
		}},
		{name: "one close panics", setup: func(rec *closeRecorder, ids []string) {
			rec.panics = map[string]any{ids[1]: "boom"}
		}},
		{name: "one metadata state fails", setup: func(*closeRecorder, []string) {}, badState: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rec := &closeRecorder{}
			pool, streams := newCloseTestPool(ctx, t, rec, 3)
			ids := make([]string, len(streams))
			for i, s := range streams {
				ids[i] = s.ID()
			}
			tc.setup(rec, ids)

			state := map[string]any{ids[0]: "lsn", ids[1]: "lsn", ids[2]: "lsn"}
			if tc.badState {
				state[ids[1]] = make(chan int)
			}
			drv := &ackingDriver{stubDriver: stubDriver{typ: "postgres"}, state: state}
			a := NewAbstractDriver(ctx, drv)

			var err error
			require.NotPanics(t, func() { err = a.streamChanges(ctx, pool, 0, streams) })

			assert.Equal(t, tc.acked, drv.acked, "slot acked")
			if tc.acked {
				require.NoError(t, err)
				assert.ElementsMatch(t, ids, rec.committed)
				return
			}
			require.Error(t, err)
			assert.ErrorIs(t, err, context.Canceled, "PostCDC saw the canceled context")
		})
	}
}
