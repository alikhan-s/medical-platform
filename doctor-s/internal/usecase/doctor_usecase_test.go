package usecase

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/alikhan-s/doctor-s/internal/model"
)

type fakeDoctorRepo struct {
	mu            sync.RWMutex
	byID          map[string]*model.Doctor
	seq           int
	createErr     error
	getByIDErr    error
	getAllErr     error
	getByEmailErr error
}

func newFakeDoctorRepo() *fakeDoctorRepo {
	return &fakeDoctorRepo{byID: make(map[string]*model.Doctor)}
}

func (f *fakeDoctorRepo) Create(_ context.Context, doctor *model.Doctor) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return f.createErr
	}
	f.seq++
	doctor.ID = fmt.Sprintf("doc-%d", f.seq)
	cp := *doctor
	f.byID[doctor.ID] = &cp
	return nil
}

func (f *fakeDoctorRepo) GetByID(_ context.Context, id string) (*model.Doctor, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.getByIDErr != nil {
		return nil, f.getByIDErr
	}
	doc, ok := f.byID[id]
	if !ok {
		return nil, model.ErrDoctorNotFound
	}
	cp := *doc
	return &cp, nil
}

func (f *fakeDoctorRepo) GetAll(_ context.Context) ([]*model.Doctor, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.getAllErr != nil {
		return nil, f.getAllErr
	}
	out := make([]*model.Doctor, 0, len(f.byID))
	for _, d := range f.byID {
		cp := *d
		out = append(out, &cp)
	}
	return out, nil
}

func (f *fakeDoctorRepo) GetByEmail(_ context.Context, email string) (*model.Doctor, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.getByEmailErr != nil {
		return nil, f.getByEmailErr
	}
	for _, d := range f.byID {
		if d.Email == email {
			cp := *d
			return &cp, nil
		}
	}
	return nil, nil
}

func TestDoctorUseCase_CreateDoctor_Success(t *testing.T) {
	repo := newFakeDoctorRepo()
	uc := NewDoctorUseCase(repo)

	doc := &model.Doctor{
		FullName:       "Dr. Gregory House",
		Specialization: "Diagnostics",
		Email:          "house@hospital.com",
	}
	if err := uc.CreateDoctor(context.Background(), doc); err != nil {
		t.Fatalf("CreateDoctor() error = %v", err)
	}
	if doc.ID == "" {
		t.Fatal("expected generated ID, got empty string")
	}

	got, err := uc.GetDoctorByID(context.Background(), doc.ID)
	if err != nil {
		t.Fatalf("GetDoctorByID() error = %v", err)
	}
	if got.FullName != doc.FullName || got.Email != doc.Email || got.Specialization != doc.Specialization {
		t.Fatalf("got %+v, want %+v", got, doc)
	}
}

func TestDoctorUseCase_CreateDoctor_Validation(t *testing.T) {
	tests := []struct {
		name    string
		doctor  model.Doctor
		wantErr error
	}{
		{
			name:    "missing full name",
			doctor:  model.Doctor{FullName: "", Email: "a@b.com"},
			wantErr: model.ErrInvalidFullName,
		},
		{
			name:    "missing email",
			doctor:  model.Doctor{FullName: "Dr. A", Email: ""},
			wantErr: model.ErrInvalidEmail,
		},
		{
			name:    "invalid email missing at",
			doctor:  model.Doctor{FullName: "Dr. A", Email: "invalid.example.com"},
			wantErr: model.ErrInvalidEmailFormat,
		},
		{
			name:    "invalid email missing domain",
			doctor:  model.Doctor{FullName: "Dr. A", Email: "user@"},
			wantErr: model.ErrInvalidEmailFormat,
		},
		{
			name:    "invalid email missing tld",
			doctor:  model.Doctor{FullName: "Dr. A", Email: "user@domain"},
			wantErr: model.ErrInvalidEmailFormat,
		},
		{
			name:    "invalid email short tld",
			doctor:  model.Doctor{FullName: "Dr. A", Email: "user@domain.c"},
			wantErr: model.ErrInvalidEmailFormat,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := newFakeDoctorRepo()
			uc := NewDoctorUseCase(repo)
			doc := tc.doctor

			err := uc.CreateDoctor(context.Background(), &doc)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("CreateDoctor() error = %v, want %v", err, tc.wantErr)
			}
			all, _ := repo.GetAll(context.Background())
			if len(all) != 0 {
				t.Fatalf("expected 0 stored doctors, got %d", len(all))
			}
		})
	}
}

func TestDoctorUseCase_CreateDoctor_UniqueEmail(t *testing.T) {
	repo := newFakeDoctorRepo()
	uc := NewDoctorUseCase(repo)

	first := &model.Doctor{FullName: "Dr. First", Specialization: "Cardiology", Email: "same@hospital.com"}
	if err := uc.CreateDoctor(context.Background(), first); err != nil {
		t.Fatalf("first CreateDoctor() error = %v", err)
	}

	dup := &model.Doctor{FullName: "Dr. Second", Specialization: "Neurology", Email: "same@hospital.com"}
	err := uc.CreateDoctor(context.Background(), dup)
	if !errors.Is(err, model.ErrEmailExists) {
		t.Fatalf("second CreateDoctor() error = %v, want %v", err, model.ErrEmailExists)
	}
}

func TestDoctorUseCase_RepoErrorsAndReads(t *testing.T) {
	repo := newFakeDoctorRepo()
	uc := NewDoctorUseCase(repo)

	if _, err := uc.GetDoctorByID(context.Background(), "missing"); !errors.Is(err, model.ErrDoctorNotFound) {
		t.Fatalf("GetDoctorByID(missing) = %v, want %v", err, model.ErrDoctorNotFound)
	}

	_ = uc.CreateDoctor(context.Background(), &model.Doctor{FullName: "Dr. One", Email: "one@hospital.com"})
	_ = uc.CreateDoctor(context.Background(), &model.Doctor{FullName: "Dr. Two", Email: "two@hospital.com"})

	all, err := uc.GetAllDoctors(context.Background())
	if err != nil {
		t.Fatalf("GetAllDoctors() error = %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("len(GetAllDoctors) = %d, want 2", len(all))
	}

	boom := errors.New("db down")
	repo.getByEmailErr = boom
	err = uc.CreateDoctor(context.Background(), &model.Doctor{FullName: "Dr. Three", Email: "three@hospital.com"})
	if !errors.Is(err, boom) {
		t.Fatalf("CreateDoctor() error = %v, want %v", err, boom)
	}
}
