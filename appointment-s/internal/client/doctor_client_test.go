package client

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/alikhan-s/appointment-s/internal/model"
	doctorpb "github.com/alikhan-s/doctor-s/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type fakeDoctorGRPCServer struct {
	doctorpb.UnimplementedDoctorServiceServer
	getDoctorFn func(ctx context.Context, req *doctorpb.GetDoctorRequest) (*doctorpb.DoctorResponse, error)
}

func (s *fakeDoctorGRPCServer) GetDoctor(ctx context.Context, req *doctorpb.GetDoctorRequest) (*doctorpb.DoctorResponse, error) {
	return s.getDoctorFn(ctx, req)
}

func setupBufconnClient(t *testing.T, srv doctorpb.DoctorServiceServer) DoctorClient {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	doctorpb.RegisterDoctorServiceServer(grpcServer, srv)

	go func() {
		_ = grpcServer.Serve(lis)
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return NewDoctorGRPCClient(conn)
}

func TestDoctorGRPCClient_CheckDoctorExists(t *testing.T) {
	srv := &fakeDoctorGRPCServer{
		getDoctorFn: func(_ context.Context, req *doctorpb.GetDoctorRequest) (*doctorpb.DoctorResponse, error) {
			switch req.GetId() {
			case "ok-doc":
				return &doctorpb.DoctorResponse{Id: "ok-doc", FullName: "Dr. House"}, nil
			case "missing-doc":
				return nil, status.Error(codes.NotFound, "doctor not found")
			default:
				return nil, status.Error(codes.Unavailable, "downstream unavailable")
			}
		},
	}

	c := setupBufconnClient(t, srv)
	ctx := context.Background()

	if err := c.CheckDoctorExists(ctx, "ok-doc"); err != nil {
		t.Fatalf("CheckDoctorExists(ok-doc) = %v, want nil", err)
	}
	if err := c.CheckDoctorExists(ctx, "missing-doc"); !errors.Is(err, model.ErrDoctorNotExists) {
		t.Fatalf("CheckDoctorExists(missing-doc) = %v, want %v", err, model.ErrDoctorNotExists)
	}
	if err := c.CheckDoctorExists(ctx, "down-doc"); !errors.Is(err, model.ErrDoctorServiceDown) {
		t.Fatalf("CheckDoctorExists(down-doc) = %v, want %v", err, model.ErrDoctorServiceDown)
	}
}
