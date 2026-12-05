package model

import (
	"errors"
	"time"
)

type Status string

const (
	StatusNew        Status = "new"
	StatusInProgress Status = "in_progress"
	StatusDone       Status = "done"
)

var (
	ErrAppointmentNotFound = errors.New("appointment not found")
	ErrInvalidTitle        = errors.New("title is required")
	ErrInvalidDoctorID     = errors.New("doctor_id is required")
	ErrDoctorNotExists     = errors.New("the referenced doctor does not exist")
	ErrDoctorServiceDown   = errors.New("failed to communicate with Doctor Service")
	ErrInvalidStatus       = errors.New("invalid status value")
	ErrInvalidTransition   = errors.New("cannot transition status from done back to new")
)

type Appointment struct {
	ID          string    `json:"id"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	DoctorID    string    `json:"doctor_id"`
	Status      Status    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}
