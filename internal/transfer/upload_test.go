package transfer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/treehash"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

func TestExactReader(t *testing.T) {
	t.Parallel()

	t.Run("exact", func(t *testing.T) {
		r := newExactReader(context.Background(), bytes.NewBufferString("abcd"), 4)
		got, err := io.ReadAll(r)
		if err != nil || string(got) != "abcd" {
			t.Fatalf("ReadAll() = %q, %v", got, err)
		}
		if err := r.Verify(); err != nil {
			t.Fatalf("Verify() error = %v", err)
		}
	})

	t.Run("short", func(t *testing.T) {
		r := newExactReader(context.Background(), bytes.NewBufferString("abc"), 4)
		_, err := io.ReadAll(r)
		if !errors.Is(err, ErrBodyTooShort) {
			t.Fatalf("ReadAll() error = %v", err)
		}
		if err := r.Verify(); !errors.Is(err, ErrBodyTooShort) {
			t.Fatalf("Verify() error = %v", err)
		}
	})

	t.Run("long", func(t *testing.T) {
		r := newExactReader(context.Background(), bytes.NewBufferString("abcde"), 4)
		got, err := io.ReadAll(r)
		if err != nil || string(got) != "abcd" {
			t.Fatalf("ReadAll() = %q, %v", got, err)
		}
		if err := r.Verify(); !errors.Is(err, ErrBodyTooLong) {
			t.Fatalf("Verify() error = %v", err)
		}
	})

	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		r := newExactReader(ctx, bytes.NewBufferString("abcd"), 4)
		var b [1]byte
		if _, err := r.Read(b[:]); !errors.Is(err, context.Canceled) {
			t.Fatalf("Read() error = %v", err)
		}
	})
}

func TestGenerateSaltDeterministic(t *testing.T) {
	t.Parallel()
	seed := bytes.Repeat([]byte{1}, 32)
	first, err := generateSalt(bytes.NewReader(seed))
	if err != nil {
		t.Fatal(err)
	}
	second, err := generateSalt(bytes.NewReader(seed))
	if err != nil {
		t.Fatal(err)
	}
	if first != second || first == "" {
		t.Fatalf("salt values = %q and %q", first, second)
	}
	if _, err := generateSalt(nil); err == nil {
		t.Fatal("expected nil random source error")
	}
}

func TestPartName(t *testing.T) {
	t.Parallel()
	pipeline := &Pipeline{}
	multi := &sqlcgen.UploadSession{Name: "movie.mkv", ExpectedSize: 10, PartSize: 4}
	single := &sqlcgen.UploadSession{Name: "movie.mkv", ExpectedSize: 4, PartSize: 4}
	unknown := &sqlcgen.UploadSession{Name: "movie.mkv", ExpectedSize: -1, PartSize: 4}
	cases := []struct {
		name    string
		session *sqlcgen.UploadSession
		partNo  int32
		want    string
	}{
		{name: "single part keeps name", session: single, partNo: 1, want: "movie.mkv"},
		{name: "unknown size keeps suffix", session: unknown, partNo: 1, want: "movie.mkv.001"},
		{name: "multi part first", session: multi, partNo: 1, want: "movie.mkv.001"},
		{name: "multi part second", session: multi, partNo: 2, want: "movie.mkv.002"},
		{name: "three digits", session: multi, partNo: 999, want: "movie.mkv.999"},
		{name: "beyond three digits", session: multi, partNo: 1000, want: "movie.mkv.1000"},
	}
	for _, tc := range cases {
		if got := pipeline.partName(tc.session, tc.partNo); got != tc.want {
			t.Fatalf("%s: partName(%d) = %q, want %q", tc.name, tc.partNo, got, tc.want)
		}
	}
}

func TestStaticKeyProvider(t *testing.T) {
	t.Parallel()
	provider := StaticKeyProvider{1: "secret"}
	if key, err := provider.Key(context.Background(), 1, 1); err != nil || key != "secret" {
		t.Fatalf("Key() = %q, %v", key, err)
	}
	if _, err := provider.Key(context.Background(), 1, 2); !errors.Is(err, ErrEncryptionKey) {
		t.Fatalf("missing key error = %v", err)
	}
}

func TestChecksumMatches(t *testing.T) {
	t.Parallel()
	value := "abc"
	if !checksumMatches("", false, nil) {
		t.Fatal("nil assertion should match")
	}
	if !checksumMatches(value, true, &value) {
		t.Fatal("equal checksum should match")
	}
	if checksumMatches(value, false, &value) {
		t.Fatal("invalid stored checksum should not match")
	}
	other := "def"
	if checksumMatches(value, true, &other) {
		t.Fatal("different checksum should not match")
	}
}

func TestDeleteUploadedCompensation(t *testing.T) {
	t.Parallel()
	storage := &deleteStorage{}
	pipeline := &Pipeline{storage: storage}
	if err := pipeline.deleteUploaded(context.Background(), 1, telegramstore.StoredPart{}); err != nil {
		t.Fatalf("empty part deletion error = %v", err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	part := telegramstore.StoredPart{ChannelID: 9, MessageID: 7}
	if err := pipeline.deleteUploaded(canceledCtx, 1, part); err != nil {
		t.Fatalf("deleteUploaded() error = %v", err)
	}
	if len(storage.deleted) != 1 || storage.deleted[0] != 7 {
		t.Fatalf("deleted messages = %#v", storage.deleted)
	}
	if storage.lastCtxErr != nil || !storage.lastHadDeadline {
		t.Fatalf("deleteUploaded() ctx err = %v, hadDeadline = %v", storage.lastCtxErr, storage.lastHadDeadline)
	}
	storage.err = errors.New("delete failed")
	if err := pipeline.deleteUploaded(context.Background(), 1, part); err == nil {
		t.Fatal("expected compensation error")
	}
}

func TestFailPartDetachesCleanupFromCanceledRequest(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	catalog := &cleanupCatalog{}
	pipeline := &Pipeline{catalog: catalog}
	cause := context.Canceled

	err := pipeline.failPart(ctx, UploadPartRequest{UploadID: uuid.New(), PartNo: 1}, uuid.New(), "request_canceled", cause)

	if !errors.Is(err, cause) {
		t.Fatalf("failPart() error = %v, want %v", err, cause)
	}
	if catalog.cleanupErr != nil {
		t.Fatalf("FailPart() context error = %v", catalog.cleanupErr)
	}
	if !catalog.hadDeadline {
		t.Fatal("FailPart() cleanup context has no deadline")
	}
}

func TestUploadPartRenewsLeaseDuringTransfer(t *testing.T) {
	t.Parallel()
	catalog := newLeaseCatalog()
	storage := &leaseStorage{waitForRenewal: catalog.renewed}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{LeaseRenewInterval: time.Millisecond})

	result, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if err != nil {
		t.Fatalf("UploadPart() error = %v", err)
	}
	if result.Part.State != sqlcgen.UploadPartStateStored || catalog.renewCount() == 0 {
		t.Fatalf("result = %#v, renewals = %d", result, catalog.renewCount())
	}
}

func TestUploadPartFinalizesPublishedMessageAfterRequestCancellation(t *testing.T) {
	t.Parallel()
	catalog := newLeaseCatalog()
	ctx, cancel := context.WithCancel(context.Background())
	storage := &leaseStorage{cancelAfterUpload: cancel}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	result, err := pipeline.UploadPart(ctx, UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if err != nil {
		t.Fatalf("UploadPart() error = %v", err)
	}
	if result.Part.State != sqlcgen.UploadPartStateStored || catalog.storeContextErr != nil {
		t.Fatalf("result = %#v, store context error = %v", result, catalog.storeContextErr)
	}
}

type fixedChannelResolver int64

func (r fixedChannelResolver) Resolve(context.Context, int64, int64) (int64, error) {
	return int64(r), nil
}

type leaseCatalog struct {
	mu              sync.Mutex
	uploadID        uuid.UUID
	leaseToken      uuid.UUID
	renewed         chan struct{}
	renewOnce       sync.Once
	renewals        int
	storeContextErr error
}

func newLeaseCatalog() *leaseCatalog {
	return &leaseCatalog{uploadID: uuid.New(), leaseToken: uuid.New(), renewed: make(chan struct{})}
}

func (c *leaseCatalog) Get(context.Context, int64, uuid.UUID) (*sqlcgen.UploadSession, error) {
	return &sqlcgen.UploadSession{}, nil
}
func (c *leaseCatalog) GetPart(context.Context, int64, uuid.UUID, int32) (*sqlcgen.UploadPart, error) {
	return nil, uploads.ErrNotFound
}
func (c *leaseCatalog) ClaimPart(context.Context, uploads.ClaimPartInput) (*uploads.ClaimPartResult, error) {
	return &uploads.ClaimPartResult{Part: &sqlcgen.UploadPart{}, LeaseToken: c.leaseToken}, nil
}
func (c *leaseCatalog) RenewPart(context.Context, uploads.RenewPartInput) error {
	c.mu.Lock()
	c.renewals++
	c.mu.Unlock()
	c.renewOnce.Do(func() { close(c.renewed) })
	return nil
}
func (c *leaseCatalog) StorePart(ctx context.Context, _ uploads.StorePartInput) (*sqlcgen.UploadPart, error) {
	c.storeContextErr = ctx.Err()
	return &sqlcgen.UploadPart{State: sqlcgen.UploadPartStateStored}, nil
}
func (*leaseCatalog) FailPart(context.Context, uploads.FailPartInput) (*sqlcgen.UploadPart, error) {
	return &sqlcgen.UploadPart{}, nil
}
func (c *leaseCatalog) renewCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.renewals
}

type leaseStorage struct {
	waitForRenewal    <-chan struct{}
	cancelAfterUpload context.CancelFunc
}

func (s *leaseStorage) Upload(ctx context.Context, request telegramstore.UploadRequest) (telegramstore.StoredPart, error) {
	if s.waitForRenewal != nil {
		select {
		case <-s.waitForRenewal:
		case <-ctx.Done():
			return telegramstore.StoredPart{}, context.Cause(ctx)
		}
	}
	data, err := io.ReadAll(request.Reader)
	if err != nil {
		return telegramstore.StoredPart{}, err
	}
	if s.cancelAfterUpload != nil {
		s.cancelAfterUpload()
	}
	return telegramstore.StoredPart{ChannelID: request.ChannelID, MessageID: 7, Size: int64(len(data))}, nil
}
func (*leaseStorage) OpenRange(context.Context, telegramstore.RangeRequest) (io.ReadCloser, error) {
	return nil, errors.New("not used")
}
func (*leaseStorage) DeleteMessages(context.Context, int64, int64, []int64) error { return nil }
func (*leaseStorage) CopyPart(context.Context, int64, int64, int64, int64) (telegramstore.StoredPart, error) {
	return telegramstore.StoredPart{}, errors.New("not used")
}
func (*leaseStorage) CreateChannel(context.Context, int64, string) (telegramstore.Channel, error) {
	return telegramstore.Channel{}, errors.New("not used")
}
func (*leaseStorage) DeleteChannel(context.Context, int64, int64) error { return nil }

type cleanupCatalog struct {
	cleanupErr  error
	hadDeadline bool
}

func (*cleanupCatalog) Get(context.Context, int64, uuid.UUID) (*sqlcgen.UploadSession, error) {
	return nil, errors.New("not used")
}
func (*cleanupCatalog) GetPart(context.Context, int64, uuid.UUID, int32) (*sqlcgen.UploadPart, error) {
	return nil, errors.New("not used")
}
func (*cleanupCatalog) ClaimPart(context.Context, uploads.ClaimPartInput) (*uploads.ClaimPartResult, error) {
	return nil, errors.New("not used")
}
func (*cleanupCatalog) RenewPart(context.Context, uploads.RenewPartInput) error {
	return errors.New("not used")
}
func (*cleanupCatalog) StorePart(context.Context, uploads.StorePartInput) (*sqlcgen.UploadPart, error) {
	return nil, errors.New("not used")
}
func (c *cleanupCatalog) FailPart(ctx context.Context, _ uploads.FailPartInput) (*sqlcgen.UploadPart, error) {
	c.cleanupErr = ctx.Err()
	_, c.hadDeadline = ctx.Deadline()
	return &sqlcgen.UploadPart{}, nil
}

type deleteStorage struct {
	deleted         []int64
	err             error
	lastCtxErr      error
	lastHadDeadline bool
}

func (*deleteStorage) Upload(context.Context, telegramstore.UploadRequest) (telegramstore.StoredPart, error) {
	return telegramstore.StoredPart{}, errors.New("not used")
}
func (*deleteStorage) OpenRange(context.Context, telegramstore.RangeRequest) (io.ReadCloser, error) {
	return nil, errors.New("not used")
}
func (s *deleteStorage) DeleteMessages(ctx context.Context, _ int64, _ int64, ids []int64) error {
	s.lastCtxErr = ctx.Err()
	_, s.lastHadDeadline = ctx.Deadline()
	if s.err != nil {
		return s.err
	}
	s.deleted = append(s.deleted, ids...)
	return nil
}
func (*deleteStorage) CopyPart(context.Context, int64, int64, int64, int64) (telegramstore.StoredPart, error) {
	return telegramstore.StoredPart{}, errors.New("not implemented")
}
func (*deleteStorage) CreateChannel(context.Context, int64, string) (telegramstore.Channel, error) {
	return telegramstore.Channel{}, errors.New("not used")
}
func (*deleteStorage) DeleteChannel(context.Context, int64, int64) error { return nil }

func TestNormalizeOptionalChecksum(t *testing.T) {
	t.Parallel()
	if value, err := normalizeOptionalChecksum(nil); err != nil || value != nil {
		t.Fatalf("nil checksum = %#v, %v", value, err)
	}
	valid := strings.Repeat("AB", treehash.DigestSize)
	normalized, err := normalizeOptionalChecksum(&valid)
	if err != nil || normalized == nil || *normalized != strings.ToLower(valid) {
		t.Fatalf("valid checksum = %#v, %v", normalized, err)
	}
	invalid := "xyz"
	if _, err := normalizeOptionalChecksum(&invalid); !errors.Is(err, ErrInvalidUpload) {
		t.Fatalf("invalid checksum error = %v", err)
	}
}

func TestRandomizedPartName(t *testing.T) {
	t.Parallel()
	pipeline := &Pipeline{config: Config{RandomizePartNames: true}}
	session := &sqlcgen.UploadSession{Name: "movie.mkv", ExpectedSize: 4, PartSize: 4}
	first := pipeline.partName(session, 1)
	second := pipeline.partName(session, 1)
	if first == second || len(first) != 64 || len(second) != 64 {
		t.Fatalf("randomized names = %q, %q", first, second)
	}
}

type storeRaceCatalog struct {
	mu          sync.Mutex
	uploadID    uuid.UUID
	leaseToken  uuid.UUID
	storeErr    error
	storeCalled bool
	verifyPart  *sqlcgen.UploadPart
	verifyErr   error
	verifySeq   []struct {
		part *sqlcgen.UploadPart
		err  error
	}
	verifyCalls  int
	failErr      error
	failCalls    int
	lastFailIn   uploads.FailPartInput
	renewResults []error
	renewCalls   int
	onRenew      func(attempt int)
	renewFn      func(ctx context.Context, attempt int) error
}

func newStoreRaceCatalog() *storeRaceCatalog {
	return &storeRaceCatalog{uploadID: uuid.New(), leaseToken: uuid.New()}
}

func (c *storeRaceCatalog) Get(context.Context, int64, uuid.UUID) (*sqlcgen.UploadSession, error) {
	return &sqlcgen.UploadSession{Name: "file.bin", ExpectedSize: 4, PartSize: 4}, nil
}

func (c *storeRaceCatalog) GetPart(ctx context.Context, _ int64, _ uuid.UUID, _ int32) (*sqlcgen.UploadPart, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.storeCalled {
		return nil, uploads.ErrNotFound
	}
	idx := c.verifyCalls
	c.verifyCalls++
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if idx < len(c.verifySeq) {
		return c.verifySeq[idx].part, c.verifySeq[idx].err
	}
	return c.verifyPart, c.verifyErr
}

func (c *storeRaceCatalog) ClaimPart(context.Context, uploads.ClaimPartInput) (*uploads.ClaimPartResult, error) {
	return &uploads.ClaimPartResult{Part: &sqlcgen.UploadPart{}, LeaseToken: c.leaseToken}, nil
}

func (c *storeRaceCatalog) RenewPart(ctx context.Context, _ uploads.RenewPartInput) error {
	c.mu.Lock()
	c.renewCalls++
	attempt := c.renewCalls
	var err error
	if attempt-1 < len(c.renewResults) {
		err = c.renewResults[attempt-1]
	}
	cb := c.onRenew
	fn := c.renewFn
	c.mu.Unlock()
	if fn != nil {
		err = fn(ctx, attempt)
	}
	if cb != nil {
		cb(attempt)
	}
	return err
}

func (c *storeRaceCatalog) StorePart(context.Context, uploads.StorePartInput) (*sqlcgen.UploadPart, error) {
	c.mu.Lock()
	c.storeCalled = true
	err := c.storeErr
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &sqlcgen.UploadPart{
		ChannelID: 9,
		MessageID: pgtype.Int8{Int64: 7, Valid: true},
		State:     sqlcgen.UploadPartStateStored,
	}, nil
}

func (c *storeRaceCatalog) FailPart(_ context.Context, in uploads.FailPartInput) (*sqlcgen.UploadPart, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failCalls++
	c.lastFailIn = in
	if c.failErr != nil {
		return nil, c.failErr
	}
	return &sqlcgen.UploadPart{State: sqlcgen.UploadPartStateFailed}, nil
}

func (c *storeRaceCatalog) renewCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.renewCalls
}

type recordingUploadStorage struct {
	mu      sync.Mutex
	deleted []int64
	wait    <-chan struct{}
}

func (s *recordingUploadStorage) Upload(ctx context.Context, request telegramstore.UploadRequest) (telegramstore.StoredPart, error) {
	if s.wait != nil {
		select {
		case <-s.wait:
		case <-ctx.Done():
			return telegramstore.StoredPart{}, context.Cause(ctx)
		}
	}
	data, err := io.ReadAll(request.Reader)
	if err != nil {
		return telegramstore.StoredPart{}, err
	}
	return telegramstore.StoredPart{ChannelID: request.ChannelID, MessageID: 7, Size: int64(len(data))}, nil
}

func (*recordingUploadStorage) OpenRange(context.Context, telegramstore.RangeRequest) (io.ReadCloser, error) {
	return nil, errors.New("not used")
}

func (s *recordingUploadStorage) DeleteMessages(_ context.Context, _ int64, _ int64, ids []int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = append(s.deleted, ids...)
	return nil
}

func (*recordingUploadStorage) CopyPart(context.Context, int64, int64, int64, int64) (telegramstore.StoredPart, error) {
	return telegramstore.StoredPart{}, errors.New("not used")
}

func (*recordingUploadStorage) CreateChannel(context.Context, int64, string) (telegramstore.Channel, error) {
	return telegramstore.Channel{}, errors.New("not used")
}

func (*recordingUploadStorage) DeleteChannel(context.Context, int64, int64) error { return nil }

func (s *recordingUploadStorage) deletedIDs() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.deleted...)
}

func TestUploadPartStorePartTimeoutAlreadyCommittedReturnsSuccessWithoutDelete(t *testing.T) {
	t.Parallel()
	catalog := newStoreRaceCatalog()
	catalog.storeErr = context.DeadlineExceeded
	catalog.verifyPart = &sqlcgen.UploadPart{
		ChannelID: 9,
		MessageID: pgtype.Int8{Int64: 7, Valid: true},
		State:     sqlcgen.UploadPartStateStored,
	}
	storage := &recordingUploadStorage{}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	result, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if err != nil {
		t.Fatalf("UploadPart() error = %v, want nil", err)
	}
	if result == nil || result.Part != catalog.verifyPart || result.Existing {
		t.Fatalf("UploadPart() result = %#v", result)
	}
	if got := storage.deletedIDs(); len(got) != 0 {
		t.Fatalf("DeleteMessages called for committed part: %v", got)
	}
	if catalog.verifyCalls != 1 || catalog.failCalls != 0 {
		t.Fatalf("verifyCalls = %d, failCalls = %d", catalog.verifyCalls, catalog.failCalls)
	}
}

func TestUploadPartStorePartTimeoutVerifyErrorSkipsDelete(t *testing.T) {
	t.Parallel()
	verifyErr := errors.New("postgres connection refused")
	catalog := newStoreRaceCatalog()
	catalog.storeErr = context.DeadlineExceeded
	catalog.verifyErr = verifyErr
	storage := &recordingUploadStorage{}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	_, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, verifyErr) {
		t.Fatalf("UploadPart() error = %v, want both store and verify errors", err)
	}
	if got := storage.deletedIDs(); len(got) != 0 {
		t.Fatalf("DeleteMessages called with unknown DB state: %v", got)
	}
	if catalog.verifyCalls != 1 || catalog.failCalls != 0 {
		t.Fatalf("verifyCalls = %d, failCalls = %d", catalog.verifyCalls, catalog.failCalls)
	}
}

func TestUploadPartStorePartTimeoutStillUploadingDeletesAndFailsLease(t *testing.T) {
	t.Parallel()
	catalog := newStoreRaceCatalog()
	catalog.storeErr = context.DeadlineExceeded
	catalog.verifyPart = &sqlcgen.UploadPart{
		ChannelID: 9,
		State:     sqlcgen.UploadPartStateUploading,
	}
	storage := &recordingUploadStorage{}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	_, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("UploadPart() error = %v, want deadline exceeded", err)
	}
	if got := storage.deletedIDs(); len(got) != 1 || got[0] != 7 {
		t.Fatalf("deleted messages = %v, want [7]", got)
	}
	if catalog.verifyCalls != 1 || catalog.failCalls != 1 || catalog.lastFailIn.LeaseToken != catalog.leaseToken {
		t.Fatalf("verifyCalls=%d failCalls=%d failToken=%v want=%v", catalog.verifyCalls, catalog.failCalls, catalog.lastFailIn.LeaseToken, catalog.leaseToken)
	}
}

func TestUploadPartStorePartTimeoutCommitsWhileFencingLease(t *testing.T) {
	t.Parallel()
	committed := &sqlcgen.UploadPart{
		ChannelID: 9,
		MessageID: pgtype.Int8{Int64: 7, Valid: true},
		State:     sqlcgen.UploadPartStateStored,
	}
	catalog := newStoreRaceCatalog()
	catalog.storeErr = context.DeadlineExceeded
	catalog.failErr = uploads.ErrLeaseLost
	catalog.verifySeq = []struct {
		part *sqlcgen.UploadPart
		err  error
	}{
		{part: &sqlcgen.UploadPart{ChannelID: 9, State: sqlcgen.UploadPartStateUploading}},
		{part: committed},
	}
	storage := &recordingUploadStorage{}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	result, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if err != nil {
		t.Fatalf("UploadPart() error = %v, want nil when StorePart commits during fence", err)
	}
	if result == nil || result.Part != committed {
		t.Fatalf("UploadPart() result = %#v", result)
	}
	if got := storage.deletedIDs(); len(got) != 0 {
		t.Fatalf("DeleteMessages called for late-committed part: %v", got)
	}
	if catalog.verifyCalls != 2 || catalog.failCalls != 1 {
		t.Fatalf("verifyCalls=%d failCalls=%d, want 2/1", catalog.verifyCalls, catalog.failCalls)
	}
}

func TestUploadPartStorePartTimeoutFenceErrorSkipsDelete(t *testing.T) {
	t.Parallel()
	fenceErr := errors.New("postgres unavailable during failPart")
	catalog := newStoreRaceCatalog()
	catalog.storeErr = context.DeadlineExceeded
	catalog.verifyPart = &sqlcgen.UploadPart{ChannelID: 9, State: sqlcgen.UploadPartStateUploading}
	catalog.failErr = fenceErr
	storage := &recordingUploadStorage{}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	_, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, fenceErr) {
		t.Fatalf("UploadPart() error = %v, want store and fence errors", err)
	}
	if got := storage.deletedIDs(); len(got) != 0 {
		t.Fatalf("DeleteMessages called when lease fence failed: %v", got)
	}
}

func TestUploadPartStorePartTimeoutDifferentStoredMessageDeletesOrphanWithoutFailPart(t *testing.T) {
	t.Parallel()
	catalog := newStoreRaceCatalog()
	catalog.storeErr = context.DeadlineExceeded
	catalog.verifyPart = &sqlcgen.UploadPart{
		ChannelID: 9,
		MessageID: pgtype.Int8{Int64: 99, Valid: true},
		State:     sqlcgen.UploadPartStateStored,
	}
	storage := &recordingUploadStorage{}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	_, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("UploadPart() error = %v, want deadline exceeded", err)
	}
	if got := storage.deletedIDs(); len(got) != 1 || got[0] != 7 {
		t.Fatalf("deleted messages = %v, want [7]", got)
	}
	if catalog.verifyCalls != 1 || catalog.failCalls != 0 {
		t.Fatalf("verifyCalls = %d, failCalls = %d", catalog.verifyCalls, catalog.failCalls)
	}
}

func TestUploadPartStorePartLeaseLostNotCommittedDeletesOrphanWithoutFailPart(t *testing.T) {
	t.Parallel()
	catalog := newStoreRaceCatalog()
	catalog.storeErr = uploads.ErrLeaseLost
	catalog.verifyPart = &sqlcgen.UploadPart{
		ChannelID: 9,
		State:     sqlcgen.UploadPartStateUploading,
	}
	storage := &recordingUploadStorage{}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	_, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if !errors.Is(err, uploads.ErrLeaseLost) {
		t.Fatalf("UploadPart() error = %v, want ErrLeaseLost", err)
	}
	if got := storage.deletedIDs(); len(got) != 1 || got[0] != 7 {
		t.Fatalf("deleted messages = %v, want [7]", got)
	}
	if catalog.verifyCalls != 1 || catalog.failCalls != 0 {
		t.Fatalf("verifyCalls = %d, failCalls = %d, want 1/0", catalog.verifyCalls, catalog.failCalls)
	}
}

func TestUploadPartStorePartLeaseLostAlreadyCommittedReturnsSuccessWithoutDelete(t *testing.T) {
	t.Parallel()
	catalog := newStoreRaceCatalog()
	catalog.storeErr = uploads.ErrLeaseLost
	catalog.verifyPart = &sqlcgen.UploadPart{
		ChannelID: 9,
		MessageID: pgtype.Int8{Int64: 7, Valid: true},
		State:     sqlcgen.UploadPartStateStored,
	}
	storage := &recordingUploadStorage{}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	result, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if err != nil {
		t.Fatalf("UploadPart() error = %v, want nil when committed part matches", err)
	}
	if result == nil || result.Part != catalog.verifyPart || result.Existing {
		t.Fatalf("UploadPart() result = %#v", result)
	}
	if got := storage.deletedIDs(); len(got) != 0 {
		t.Fatalf("DeleteMessages called for committed part on ErrLeaseLost: %v", got)
	}
	if catalog.verifyCalls != 1 || catalog.failCalls != 0 {
		t.Fatalf("verifyCalls = %d, failCalls = %d, want 1/0", catalog.verifyCalls, catalog.failCalls)
	}
}

func TestUploadPartStorePartLeaseLostVerifyErrorSkipsDelete(t *testing.T) {
	t.Parallel()
	verifyErr := errors.New("postgres unavailable during verify")
	catalog := newStoreRaceCatalog()
	catalog.storeErr = uploads.ErrLeaseLost
	catalog.verifyErr = verifyErr
	storage := &recordingUploadStorage{}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{})

	_, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if !errors.Is(err, uploads.ErrLeaseLost) || !errors.Is(err, verifyErr) {
		t.Fatalf("UploadPart() error = %v, want ErrLeaseLost and verifyErr", err)
	}
	if got := storage.deletedIDs(); len(got) != 0 {
		t.Fatalf("DeleteMessages called with unknown DB state on ErrLeaseLost: %v", got)
	}
	if catalog.verifyCalls != 1 || catalog.failCalls != 0 {
		t.Fatalf("verifyCalls = %d, failCalls = %d, want 1/0", catalog.verifyCalls, catalog.failCalls)
	}
}

func TestUploadPartRenewLeaseSurvivesTransientError(t *testing.T) {
	t.Parallel()
	recovered := make(chan struct{})
	var once sync.Once
	catalog := newStoreRaceCatalog()
	catalog.renewResults = []error{context.DeadlineExceeded, nil}
	catalog.onRenew = func(attempt int) {
		if attempt >= 2 {
			once.Do(func() { close(recovered) })
		}
	}
	storage := &recordingUploadStorage{wait: recovered}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{LeaseRenewInterval: 2 * time.Millisecond})

	result, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if err != nil {
		t.Fatalf("UploadPart() error = %v, want success after transient renew recovery", err)
	}
	if result == nil || result.Part.State != sqlcgen.UploadPartStateStored {
		t.Fatalf("UploadPart() result = %#v", result)
	}
	if catalog.renewCount() < 2 {
		t.Fatalf("renewCalls = %d, want >= 2", catalog.renewCount())
	}
}

func TestUploadPartRenewLeaseCancelsImmediatelyOnLeaseLost(t *testing.T) {
	t.Parallel()
	catalog := newStoreRaceCatalog()
	catalog.renewResults = []error{uploads.ErrLeaseLost}
	storage := &recordingUploadStorage{wait: make(chan struct{})}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{LeaseRenewInterval: 2 * time.Millisecond})

	_, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if !errors.Is(err, uploads.ErrLeaseLost) {
		t.Fatalf("UploadPart() error = %v, want ErrLeaseLost", err)
	}
	if catalog.renewCount() != 1 {
		t.Fatalf("renewCalls = %d, want 1", catalog.renewCount())
	}
}

func TestUploadPartRenewLeaseCancelsAfterConsecutiveTransientErrors(t *testing.T) {
	t.Parallel()
	catalog := newStoreRaceCatalog()
	catalog.renewResults = []error{
		context.DeadlineExceeded,
		context.DeadlineExceeded,
		context.DeadlineExceeded,
	}
	storage := &recordingUploadStorage{wait: make(chan struct{})}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{LeaseRenewInterval: 2 * time.Millisecond})

	_, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("UploadPart() error = %v, want context.DeadlineExceeded", err)
	}
	if catalog.renewCount() != maxLeaseRenewFailures {
		t.Fatalf("renewCalls = %d, want %d", catalog.renewCount(), maxLeaseRenewFailures)
	}
}

func TestUploadPartRenewLeaseCancelsWhenLeaseBudgetExhausted(t *testing.T) {
	t.Parallel()
	catalog := newStoreRaceCatalog()
	catalog.renewFn = func(ctx context.Context, _ int) error {
		<-ctx.Done()
		return ctx.Err()
	}
	storage := &recordingUploadStorage{wait: make(chan struct{})}
	pipeline := NewPipeline(catalog, fixedChannelResolver(9), storage, nil, Config{
		LeaseRenewInterval: 5 * time.Millisecond,
		LeaseTTL:           24 * time.Millisecond,
	})

	start := time.Now()
	_, err := pipeline.UploadPart(context.Background(), UploadPartRequest{
		UserID: 1, UploadID: catalog.uploadID, PartNo: 1, PlainSize: 4, Body: bytes.NewBufferString("data"),
	})
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("UploadPart() error = %v, want context.DeadlineExceeded", err)
	}
	if catalog.renewCount() != 1 {
		t.Fatalf("renewCalls = %d, want 1 before lease budget exhaustion", catalog.renewCount())
	}
	if elapsed >= time.Second {
		t.Fatalf("UploadPart() took %v, expected cancellation within LeaseTTL budget", elapsed)
	}
}
