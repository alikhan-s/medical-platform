package usecase

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/alikhan-s/appointment-s/internal/model"
)

type fakeApptRepo struct {
	mu           sync.RWMutex
	byID         map[string]*model.Appointment
	seq          int
	createErr    error
	updateStatus error
}

func newFakeApptRepo() *fakeApptRepo {
	return &fakeApptRepo{byID: make(map[string]*model.Appointment)}
}

func (f *fakeApptRepo) Create(_ context.Context, appt *model.Appointment) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return f.createErr
	}
	f.seq++
	appt.ID = fmt.Sprintf("appt-%d", f.seq)
	cp := *appt
	f.byID[appt.ID] = &cp
	return nil
}

func (f *fakeApptRepo) GetByID(_ context.Context, id string) (*model.Appointment, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	a, ok := f.byID[id]
	if !ok {
		return nil, model.ErrAppointmentNotFound
	}
	cp := *a
	return &cp, nil
}

func (f *fakeApptRepo) GetAll(_ context.Context) ([]*model.Appointment, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]*model.Appointment, 0, len(f.byID))
	for _, a := range f.byID {
		cp := *a
		out = append(out, &cp)
	}
	return out, nil
}

func (f *fakeApptRepo) UpdateStatus(_ context.Context, id string, status model.Status) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updateStatus != nil {
		return f.updateStatus
	}
	a, ok := f.byID[id]
	if !ok {
		return model.ErrAppointmentNotFound
	}
	a.Status = status
	a.UpdatedAt = time.Now().UTC()
	return nil
}

type fakeDoctorClient struct {
	calls  int
	lastID string
	err    error
}

func (f *fakeDoctorClient) CheckDoctorExists(_ context.Context, doctorID string) error {
	f.calls++
	f.lastID = doctorID
	return f.err
}

func TestAppointmentUseCase_Create_SuccessAndDoctorCheck(t *testing.T) {
	repo := newFakeApptRepo()
	docClient := &fakeDoctorClient{}
	uc := NewAppointmentUseCase(repo, docClient)

	appt := &model.Appointment{
		Title:       "Annual checkup",
		Description: "Routine exam",
		DoctorID:    "doc-42",
	}
	if err := uc.Create(context.Background(), appt); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if docClient.calls != 1 || docClient.lastID != "doc-42" {
		t.Fatalf("CheckDoctorExists calls=%d lastID=%q, want (1, doc-42)", docClient.calls, docClient.lastID)
	}
	if appt.ID == "" {
		t.Fatal("expected generated appointment ID")
	}
	if appt.Status != model.StatusNew {
		t.Fatalf("status = %q, want %q", appt.Status, model.StatusNew)
	}
	if appt.CreatedAt.IsZero() || appt.UpdatedAt.IsZero() {
		t.Fatal("expected CreatedAt and UpdatedAt to be populated")
	}
}

func TestAppointmentUseCase_Create_ValidationAndDoctorErrors(t *testing.T) {
	tests := []struct {
		name           string
		appt           model.Appointment
		docErr         error
		wantErr        error
		wantDocChecked bool
	}{
		{
			name:           "missing title",
			appt:           model.Appointment{DoctorID: "doc-1"},
			wantErr:        model.ErrInvalidTitle,
			wantDocChecked: false,
		},
		{
			name:           "missing doctor_id",
			appt:           model.Appointment{Title: "Checkup"},
			wantErr:        model.ErrInvalidDoctorID,
			wantDocChecked: false,
		},
		{
			name:           "doctor does not exist",
			appt:           model.Appointment{Title: "Checkup", DoctorID: "missing-doc"},
			docErr:         model.ErrDoctorNotExists,
			wantErr:        model.ErrDoctorNotExists,
			wantDocChecked: true,
		},
		{
			name:           "doctor service unavailable",
			appt:           model.Appointment{Title: "Checkup", DoctorID: "doc-1"},
			docErr:         model.ErrDoctorServiceDown,
			wantErr:        model.ErrDoctorServiceDown,
			wantDocChecked: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := newFakeApptRepo()
			docClient := &fakeDoctorClient{err: tc.docErr}
			uc := NewAppointmentUseCase(repo, docClient)

			appt := tc.appt
			err := uc.Create(context.Background(), &appt)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Create() error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantDocChecked && docClient.calls != 1 {
				t.Fatalf("CheckDoctorExists calls = %d, want 1", docClient.calls)
			}
			if !tc.wantDocChecked && docClient.calls != 0 {
				t.Fatalf("CheckDoctorExists calls = %d, want 0", docClient.calls)
			}
			all, _ := repo.GetAll(context.Background())
			if len(all) != 0 {
				t.Fatalf("expected no persisted appointments, got %d", len(all))
			}
		})
	}
}

func TestAppointmentUseCase_StatusTransitions(t *testing.T) {
	repo := newFakeApptRepo()
	docClient := &fakeDoctorClient{}
	uc := NewAppointmentUseCase(repo, docClient)
	ctx := context.Background()

	appt := &model.Appointment{Title: "Consultation", DoctorID: "doc-1"}
	if err := uc.Create(ctx, appt); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	// new -> in_progress -> done
	if err := uc.UpdateStatus(ctx, appt.ID, model.StatusInProgress); err != nil {
		t.Fatalf("new -> in_progress error = %v", err)
	}
	got, _ := uc.GetByID(ctx, appt.ID)
	if got.Status != model.StatusInProgress {
		t.Fatalf("status = %q, want in_progress", got.Status)
	}

	if err := uc.UpdateStatus(ctx, appt.ID, model.StatusDone); err != nil {
		t.Fatalf("in_progress -> done error = %v", err)
	}
	got, _ = uc.GetByID(ctx, appt.ID)
	if got.Status != model.StatusDone {
		t.Fatalf("status = %q, want done", got.Status)
	}

	// done -> new is forbidden
	if err := uc.UpdateStatus(ctx, appt.ID, model.StatusNew); !errors.Is(err, model.ErrInvalidTransition) {
		t.Fatalf("done -> new error = %v, want %v", err, model.ErrInvalidTransition)
	}

	// invalid status rejected
	if err := uc.UpdateStatus(ctx, appt.ID, model.Status("cancelled")); !errors.Is(err, model.ErrInvalidStatus) {
		t.Fatalf("invalid status error = %v, want %v", err, model.ErrInvalidStatus)
	}

	// missing appointment returns ErrAppointmentNotFound
	if err := uc.UpdateStatus(ctx, "no-such-id", model.StatusDone); !errors.Is(err, model.ErrAppointmentNotFound) {
		t.Fatalf("missing ID error = %v, want %v", err, model.ErrAppointmentNotFound)
	}

	// GetAll returns created appointment
	all, err := uc.GetAll(ctx)
	if err != nil || len(all) != 1 {
		t.Fatalf("GetAll = (%d, %v), want (1, nil)", len(all), err)
	}
}
