package cache

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alikhan-s/doctor-s/internal/model"
)

type fakeDoctorUC struct {
	mu           sync.Mutex
	doctors      map[string]*model.Doctor
	createCalls  int
	getByIDCalls int
	getAllCalls  int
	createErr    error
	getByIDErr   error
	getAllErr    error
}

func newFakeDoctorUC() *fakeDoctorUC {
	return &fakeDoctorUC{doctors: make(map[string]*model.Doctor)}
}

func (f *fakeDoctorUC) CreateDoctor(_ context.Context, d *model.Doctor) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	if f.createErr != nil {
		return f.createErr
	}
	if d.ID == "" {
		d.ID = "doc-new"
	}
	cp := *d
	f.doctors[d.ID] = &cp
	return nil
}

func (f *fakeDoctorUC) GetDoctorByID(_ context.Context, id string) (*model.Doctor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getByIDCalls++
	if f.getByIDErr != nil {
		return nil, f.getByIDErr
	}
	d, ok := f.doctors[id]
	if !ok {
		return nil, model.ErrDoctorNotFound
	}
	cp := *d
	return &cp, nil
}

func (f *fakeDoctorUC) GetAllDoctors(_ context.Context) ([]*model.Doctor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getAllCalls++
	if f.getAllErr != nil {
		return nil, f.getAllErr
	}
	out := make([]*model.Doctor, 0, len(f.doctors))
	for _, d := range f.doctors {
		cp := *d
		out = append(out, &cp)
	}
	return out, nil
}

func TestDoctorCacheUseCase_MissThenHit(t *testing.T) {
	mr := miniredis.RunT(t)
	cacheRepo := NewRedisRepository(mr.Addr(), "doctor")
	t.Cleanup(func() { _ = cacheRepo.Close() })

	inner := newFakeDoctorUC()
	inner.doctors["doc-1"] = &model.Doctor{
		ID:             "doc-1",
		FullName:       "Dr. House",
		Specialization: "Diagnostics",
		Email:          "house@hospital.com",
	}

	uc := NewDoctorCacheUseCase(inner, cacheRepo)
	ctx := context.Background()

	// 1st GetDoctorByID -> miss -> inner -> SET
	got1, err := uc.GetDoctorByID(ctx, "doc-1")
	if err != nil {
		t.Fatalf("first GetDoctorByID error = %v", err)
	}
	if got1.FullName != "Dr. House" {
		t.Fatalf("got %+v, want Dr. House", got1)
	}
	if inner.getByIDCalls != 1 {
		t.Fatalf("getByIDCalls = %d, want 1", inner.getByIDCalls)
	}
	if !mr.Exists("doctor:doctor:doc-1") {
		t.Fatal("expected doctor:doctor:doc-1 key to exist in Redis")
	}

	// 2nd GetDoctorByID -> cache hit -> inner not called again
	got2, err := uc.GetDoctorByID(ctx, "doc-1")
	if err != nil {
		t.Fatalf("second GetDoctorByID error = %v", err)
	}
	if got2.Email != "house@hospital.com" {
		t.Fatalf("cached doctor mismatch: %+v", got2)
	}
	if inner.getByIDCalls != 1 {
		t.Fatalf("getByIDCalls = %d after cache hit, want 1", inner.getByIDCalls)
	}
}

func TestDoctorCacheUseCase_ListAndInvalidateOnCreate(t *testing.T) {
	mr := miniredis.RunT(t)
	cacheRepo := NewRedisRepository(mr.Addr(), "doctor")
	t.Cleanup(func() { _ = cacheRepo.Close() })

	inner := newFakeDoctorUC()
	inner.doctors["doc-1"] = &model.Doctor{ID: "doc-1", FullName: "Dr. One", Email: "one@hospital.com"}
	uc := NewDoctorCacheUseCase(inner, cacheRepo)
	ctx := context.Background()

	// Warm list cache
	list1, err := uc.GetAllDoctors(ctx)
	if err != nil || len(list1) != 1 {
		t.Fatalf("first GetAllDoctors = (%d, %v), want (1, nil)", len(list1), err)
	}
	if !mr.Exists("doctor:list:all") {
		t.Fatal("expected doctor:list:all key to be cached")
	}

	// Second call hits cache
	list2, err := uc.GetAllDoctors(ctx)
	if err != nil || len(list2) != 1 {
		t.Fatalf("second GetAllDoctors = (%d, %v)", len(list2), err)
	}
	if inner.getAllCalls != 1 {
		t.Fatalf("getAllCalls = %d, want 1", inner.getAllCalls)
	}

	// Failed create must NOT invalidate list cache
	inner.createErr = errors.New("db error")
	if err := uc.CreateDoctor(ctx, &model.Doctor{FullName: "Fail", Email: "fail@hospital.com"}); err == nil {
		t.Fatal("expected error from failing inner CreateDoctor")
	}
	if !mr.Exists("doctor:list:all") {
		t.Fatal("expected doctor:list:all to remain when CreateDoctor fails")
	}

	// Successful create invalidates doctor:list:all
	inner.createErr = nil
	if err := uc.CreateDoctor(ctx, &model.Doctor{ID: "doc-2", FullName: "Dr. Two", Email: "two@hospital.com"}); err != nil {
		t.Fatalf("CreateDoctor error = %v", err)
	}
	if mr.Exists("doctor:list:all") {
		t.Fatal("expected doctor:list:all to be invalidated after CreateDoctor")
	}

	list3, err := uc.GetAllDoctors(ctx)
	if err != nil || len(list3) != 2 {
		t.Fatalf("GetAllDoctors after invalidation = (%d, %v), want (2, nil)", len(list3), err)
	}
	if inner.getAllCalls != 2 {
		t.Fatalf("getAllCalls = %d, want 2", inner.getAllCalls)
	}
}

func TestDoctorCacheUseCase_RedisDownFallsThrough(t *testing.T) {
	mr := miniredis.RunT(t)
	cacheRepo := NewRedisRepository(mr.Addr(), "doctor")
	t.Cleanup(func() { _ = cacheRepo.Close() })
	mr.Close()

	inner := newFakeDoctorUC()
	inner.doctors["doc-1"] = &model.Doctor{ID: "doc-1", FullName: "Dr. Fallback", Email: "fb@hospital.com"}
	uc := NewDoctorCacheUseCase(inner, cacheRepo)
	ctx := context.Background()

	got, err := uc.GetDoctorByID(ctx, "doc-1")
	if err != nil || got.FullName != "Dr. Fallback" {
		t.Fatalf("GetDoctorByID with Redis down = (%+v, %v)", got, err)
	}
	if err := uc.CreateDoctor(ctx, &model.Doctor{ID: "doc-2", FullName: "Dr. Two", Email: "two@hospital.com"}); err != nil {
		t.Fatalf("CreateDoctor with Redis down = %v", err)
	}
}
