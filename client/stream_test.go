// Copyright 2026 Tigris Data, Inc.
// SPDX-License-Identifier: Apache-2.0

package cacheclient

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "github.com/tigrisdata/ocache/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type cancelTestServer struct {
	*mockCacheServiceServer
	received chan struct{}
	done     chan error
}

func (s *cancelTestServer) Put(stream pb.CacheService_PutServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	close(s.received)
	_, err := stream.Recv()
	s.done <- err
	return err
}

func (s *cancelTestServer) PutStreamIfVersion(stream pb.CacheService_PutStreamIfVersionServer) error {
	// The first message contains only the key and CAS metadata.
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if _, err := stream.Recv(); err != nil {
		return err
	}
	close(s.received)
	_, err := stream.Recv()
	s.done <- err
	return err
}

func (s *cancelTestServer) Get(_ *pb.GetRequest, stream pb.CacheService_GetServer) error {
	if err := stream.Send(&pb.GetResponse{Data: []byte("data")}); err != nil {
		return err
	}
	<-stream.Context().Done()
	s.done <- stream.Context().Err()
	return stream.Context().Err()
}

func (s *cancelTestServer) GetStreamWithVersion(_ *pb.GetRequest, stream pb.CacheService_GetStreamWithVersionServer) error {
	if err := stream.Send(&pb.GetWithVersionResponse{Found: true, Version: 2}); err != nil {
		return err
	}
	if err := stream.Send(&pb.GetWithVersionResponse{Data: []byte("data")}); err != nil {
		return err
	}
	<-stream.Context().Done()
	s.done <- stream.Context().Err()
	return stream.Context().Err()
}

// Fail only after the server has received the first chunk. Otherwise a
// cancelled upload might never reach the handler.
type failAfterReceive chan struct{}

func (r failAfterReceive) Read([]byte) (int, error) {
	select {
	case <-r:
		return 0, errors.New("simulated read failure")
	case <-time.After(5 * time.Second):
		return 0, errors.New("server did not receive chunk")
	}
}

func TestStreamCancellationOnLocalError(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode ConnectionMode
		run  func(context.Context, CacheClient, io.Reader) error
		want string
	}{
		{"PutStream", ModeSimple, func(ctx context.Context, c CacheClient, r io.Reader) error {
			return c.PutStream(ctx, "k", r, 0)
		}, "simulated read failure"},
		{"PutStreamIfVersion", ModeSimple, func(ctx context.Context, c CacheClient, r io.Reader) error {
			_, err := c.PutStreamIfVersion(ctx, "k", r, 0, 0)
			return err
		}, "simulated read failure"},
		{"GetStream", ModeSimple, func(ctx context.Context, c CacheClient, _ io.Reader) error {
			return c.GetStream(ctx, "k", &failingWriter{})
		}, "simulated write failure"},
		{"GetRangeStream", ModeSimple, func(ctx context.Context, c CacheClient, _ io.Reader) error {
			return c.GetRangeStream(ctx, "k", 1, 5, &failingWriter{})
		}, "simulated write failure"},
		{"GetStreamWithVersion", ModeSimple, func(ctx context.Context, c CacheClient, _ io.Reader) error {
			_, _, err := c.GetStreamWithVersion(ctx, "k", &failingWriter{})
			return err
		}, "simulated write failure"},
		{"ClusterGetStream", ModeCluster, func(ctx context.Context, c CacheClient, _ io.Reader) error {
			return c.GetStream(ctx, "k", &failingWriter{})
		}, "simulated write failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "localhost:0")
			require.NoError(t, err)
			addrs := []string{lis.Addr().String()}
			svc := &cancelTestServer{newMockCacheServiceServer(), make(chan struct{}), make(chan error, 1)}
			svc.SetClusterTopology(setupSimpleTopology(addrs))
			server := grpc.NewServer()
			pb.RegisterCacheServiceServer(server, svc)
			go server.Serve(lis)
			defer server.Stop()
			c, err := NewWithConfig(&ClientConfig{Mode: tc.mode, Addrs: addrs, ConnectionPoolSize: 1})
			require.NoError(t, err)
			defer c.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r := io.MultiReader(strings.NewReader("data"), failAfterReceive(svc.received))
			require.EqualError(t, tc.run(ctx, c, r), tc.want)
			select {
			case err := <-svc.done:
				if !errors.Is(err, context.Canceled) {
					require.Equal(t, codes.Canceled, status.Code(err))
				}
			case <-time.After(2 * time.Second):
				t.Fatal("server handler still waiting after local I/O failure")
			}
			require.NoError(t, ctx.Err())
		})
	}
}
