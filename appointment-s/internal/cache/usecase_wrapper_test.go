package cache

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alikhan-s/appointment-s/internal/model"
)

type fakeApptUC struct {
	mu           sync.Mutex
	appts        map[string]*model.Appointment
	createCalls  int
	getByIDCalls int
	getAllCalls  int
	updateCalls  int
}

func newFakeApptUC() *fakeApptUC {
	return &fakeApptUC{appts: make(map[string]*model.Appointment)}
}

func (f *fakeApptUC) Create(_ context.Context, appt *model.Appointment) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	if appt.ID == "" {
		appt.ID = "appt-new"
	}
	appt.Status = model.StatusNew
	cp := *appt
	f.appts[appt.ID] = &cp
	return nil
}

func (f *fakeApptUC) GetByID(_ context.Context, id string) (*model.Appointment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getByIDCalls++
	a, ok := f.appts[id]
	if !ok {
		return nil, model.ErrAppointmentNotFound
	}
	cp := *a
	return &cp, nil
}

func (f *fakeApptUC) GetAll(_ context.Context) ([]*model.Appointment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getAllCalls++
	out := make([]*model.Appointment, 0, len(f.appts))
	for _, a := range f.appts {
		cp := *a
		out = append(out, &cp)
	}
	return out, nil
}

func (f *fakeApptUC) UpdateStatus(_ context.Context, id string, newStatus model.Status) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateCalls++
	a, ok := f.appts[id]
	if !ok {
		return model.ErrAppointmentNotFound
	}
	a.Status = newStatus
	a.UpdatedAt = time.Now().UTC()
	return nil
}

func TestAppointmentCacheUseCase_MissHitAndWriteThrough(t *testing.T) {
	mr := miniredis.RunT(t)
	cacheRepo := NewRedisRepository(mr.Addr(), "appointment")
	t.Cleanup(func() { _ = cacheRepo.Close() })

	inner := newFakeApptUC()
	now := time.Now().UTC().Truncate(time.Second)
	inner.appts["appt-1"] = &model.Appointment{
		ID:        "appt-1",
		Title:     "Checkup",
		DoctorID:  "doc-1",
		Status:    model.StatusNew,
		CreatedAt: now,
		UpdatedAt: now,
	}

	uc := NewAppointmentCacheUseCase(inner, cacheRepo)
	ctx := context.Background()

	// 1. GetByID miss -> inner -> SET
	got1, err := uc.GetByID(ctx, "appt-1")
	if err != nil || got1.Status != model.StatusNew {
		t.Fatalf("first GetByID = (%+v, %v)", got1, err)
	}
	if inner.getByIDCalls != 1 || !mr.Exists("appointment:appointment:appt-1") {
		t.Fatalf("expected inner call=1 and Redis key cached, got calls=%d", inner.getByIDCalls)
	}

	// 2. GetByID hit -> inner NOT called
	got2, err := uc.GetByID(ctx, "appt-1")
	if err != nil || got2.Title != "Checkup" {
		t.Fatalf("second GetByID = (%+v, %v)", got2, err)
	}
	if inner.getByIDCalls != 1 {
		t.Fatalf("getByIDCalls = %d after cache hit, want 1", inner.getByIDCalls)
	}

	// 3. Warm list cache, then UpdateStatus -> write-through per-ID + invalidate list
	if _, err := uc.GetAll(ctx); err != nil {
		t.Fatalf("GetAll error = %v", err)
	}
	if !mr.Exists("appointment:list:all") {
		t.Fatal("expected appointment:list:all to be cached")
	}

	if err := uc.UpdateStatus(ctx, "appt-1", model.StatusDone); err != nil {
		t.Fatalf("UpdateStatus error = %v", err)
	}
	if mr.Exists("appointment:list:all") {
		t.Fatal("expected appointment:list:all to be invalidated after UpdateStatus")
	}
	// UpdateStatus refetched once (getByIDCalls == 2) and refreshed the cache.
	if inner.getByIDCalls != 2 {
		t.Fatalf("getByIDCalls = %d after write-through, want 2", inner.getByIDCalls)
	}

	// Subsequent GetByID hits refreshed cache with status == done (no extra inner call).
	got3, err := uc.GetByID(ctx, "appt-1")
	if err != nil || got3.Status != model.StatusDone {
		t.Fatalf("GetByID after write-through = (%+v, %v), want status done", got3, err)
	}
	if inner.getByIDCalls != 2 {
		t.Fatalf("getByIDCalls = %d, want 2 (served from refreshed cache)", inner.getByIDCalls)
	}
}

func TestAppointmentCacheUseCase_CreateWriteAroundAndListInvalidation(t *testing.T) {
	mr := miniredis.RunT(t)
	cacheRepo := NewRedisRepository(mr.Addr(), "appointment")
	t.Cleanup(func() { _ = cacheRepo.Close() })

	inner := newFakeApptUC()
	uc := NewAppointmentCacheUseCase(inner, cacheRepo)
	ctx := context.Background()

	// Warm list cache
	if _, err := uc.GetAll(ctx); err != nil {
		t.Fatalf("GetAll error = %v", err)
	}
	if !mr.Exists("appointment:list:all") {
		t.Fatal("expected appointment:list:all cached")
	}

	// Create uses write-around: invalidates list without warming per-ID key
	created := &model.Appointment{ID: "appt-wa", Title: "Follow-up", DoctorID: "doc-1"}
	if err := uc.Create(ctx, created); err != nil {
		t.Fatalf("Create error = %v", err)
	}
	if mr.Exists("appointment:list:all") {
		t.Fatal("expected appointment:list:all invalidated on Create")
	}
	if mr.Exists("appointment:appointment:appt-wa") {
		t.Fatal("expected per-ID key not warmed on Create (write-around)")
	}
}

func TestAppointmentCacheUseCase_RedisDownFallsThrough(t *testing.T) {
	mr := miniredis.RunT(t)
	cacheRepo := NewRedisRepository(mr.Addr(), "appointment")
	t.Cleanup(func() { _ = cacheRepo.Close() })
	mr.Close()

	inner := newFakeApptUC()
	inner.appts["appt-1"] = &model.Appointment{ID: "appt-1", Title: "Checkup", DoctorID: "doc-1", Status: model.StatusNew}
	uc := NewAppointmentCacheUseCase(inner, cacheRepo)
	ctx := context.Background()

	got, err := uc.GetByID(ctx, "appt-1")
	if err != nil || got.Title != "Checkup" {
		t.Fatalf("GetByID with Redis down = (%+v, %v)", got, err)
	}
	if err := uc.UpdateStatus(ctx, "appt-1", model.StatusDone); err != nil {
		t.Fatalf("UpdateStatus with Redis down = %v", err)
	}
}
