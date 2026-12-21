// Copyright 2026 Tigris Data, Inc.
// SPDX-License-Identifier: Apache-2.0

package embedded

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clusterpb "github.com/tigrisdata/ocache/coordinator/proto"
	"github.com/tigrisdata/ocache/coordinator/ring"
	pb "github.com/tigrisdata/ocache/proto"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func reserveLoopbackPort(t *testing.T) int {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := lis.Addr().(*net.TCPAddr).Port
	require.NoError(t, lis.Close())
	return port
}

type rawGRPCResponse struct {
	statusCode codes.Code
	message    string
	body       []byte
}

func sendRawGRPCRequest(addr, path string, reqPayload []byte) (rawGRPCResponse, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return rawGRPCResponse{}, fmt.Errorf("dial %s: %w", addr, err)
	}
	defer func() { _ = conn.Close() }()

	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return rawGRPCResponse{}, fmt.Errorf("set deadline: %w", err)
	}

	if _, err := io.WriteString(conn, http2.ClientPreface); err != nil {
		return rawGRPCResponse{}, fmt.Errorf("write client preface: %w", err)
	}

	framer := http2.NewFramer(conn, conn)
	framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)

	if err := framer.WriteSettings(); err != nil {
		return rawGRPCResponse{}, fmt.Errorf("write settings: %w", err)
	}

	var hdrBuf bytes.Buffer
	enc := hpack.NewEncoder(&hdrBuf)
	for _, hf := range []hpack.HeaderField{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: addr},
		{Name: ":path", Value: path},
		{Name: "content-type", Value: "application/grpc"},
		{Name: "te", Value: "trailers"},
	} {
		if err := enc.WriteField(hf); err != nil {
			return rawGRPCResponse{}, fmt.Errorf("encode header %s: %w", hf.Name, err)
		}
	}

	const streamID uint32 = 1
	if err := framer.WriteHeaders(http2.HeadersFrameParam{
		StreamID:      streamID,
		BlockFragment: hdrBuf.Bytes(),
		EndHeaders:    true,
		EndStream:     false,
	}); err != nil {
		return rawGRPCResponse{}, fmt.Errorf("write headers: %w", err)
	}

	framed := make([]byte, 5+len(reqPayload))
	framed[0] = 0 // uncompressed
	binary.BigEndian.PutUint32(framed[1:5], uint32(len(reqPayload)))
	copy(framed[5:], reqPayload)

	if err := framer.WriteData(streamID, true, framed); err != nil {
		return rawGRPCResponse{}, fmt.Errorf("write data: %w", err)
	}

	headers := make(map[string]string)
	var body bytes.Buffer

	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return rawGRPCResponse{}, fmt.Errorf("read frame: %w", err)
		}

		switch f := frame.(type) {
		case *http2.SettingsFrame:
			if !f.IsAck() {
				if err := framer.WriteSettingsAck(); err != nil {
					return rawGRPCResponse{}, fmt.Errorf("write settings ack: %w", err)
				}
			}
		case *http2.PingFrame:
			if !f.IsAck() {
				if err := framer.WritePing(true, f.Data); err != nil {
					return rawGRPCResponse{}, fmt.Errorf("write ping ack: %w", err)
				}
			}
		case *http2.MetaHeadersFrame:
			if f.StreamID != streamID {
				continue
			}
			for _, field := range f.Fields {
				headers[field.Name] = field.Value
			}
			if f.StreamEnded() {
				goto done
			}
		case *http2.DataFrame:
			if f.StreamID != streamID {
				continue
			}
			body.Write(f.Data())
			if f.StreamEnded() {
				goto done
			}
		case *http2.RSTStreamFrame:
			if f.StreamID == streamID {
				return rawGRPCResponse{}, fmt.Errorf("stream reset: %v", f.ErrCode)
			}
		case *http2.GoAwayFrame:
			return rawGRPCResponse{}, fmt.Errorf("goaway: %v (%s)", f.ErrCode, string(f.DebugData()))
		}
	}

done:
	statusStr, ok := headers["grpc-status"]
	if !ok {
		return rawGRPCResponse{}, errors.New("missing grpc-status header in response")
	}
	codeInt, err := strconv.Atoi(statusStr)
	if err != nil {
		return rawGRPCResponse{}, fmt.Errorf("parse grpc-status %q: %w", statusStr, err)
	}
	return rawGRPCResponse{
		statusCode: codes.Code(codeInt),
		message:    headers["grpc-message"],
		body:       body.Bytes(),
	}, nil
}

func TestStartGRPCServer_RejectsMissingLeadingSlashPath(t *testing.T) {
	grpcPort := reserveLoopbackPort(t)
	clusterPort := reserveLoopbackPort(t)
	grpcAddr := fmt.Sprintf("127.0.0.1:%d", grpcPort)
	clusterAddr := fmt.Sprintf("127.0.0.1:%d", clusterPort)

	deniedUnary := map[string]bool{
		clusterpb.ClusterService_GetClusterState_FullMethodName: true,
	}
	deniedStream := map[string]bool{
		pb.CacheService_Get_FullMethodName: true,
	}

	var unaryInterceptorCalls atomic.Int64
	var streamInterceptorCalls atomic.Int64

	// Unary authz mirrors google.golang.org/grpc/authz (internal/xds/rbac),
	// which extracts the request path from grpc.Method(ctx) (the HTTP/2 :path).
	unaryAuthz := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		unaryInterceptorCalls.Add(1)
		ctxMethod, ok := grpc.Method(ctx)
		if ok && deniedUnary[ctxMethod] {
			return nil, status.Error(codes.PermissionDenied, "denied by path policy")
		}
		return handler(ctx, req)
	}
	// Stream authz checks info.FullMethod, which gRPC populates from the HTTP/2 :path.
	streamAuthz := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		streamInterceptorCalls.Add(1)
		if deniedStream[info.FullMethod] {
			return status.Error(codes.PermissionDenied, "denied by path policy")
		}
		return handler(srv, ss)
	}

	client, err := New(&Config{
		DiskPath:      t.TempDir(),
		TTL:           time.Hour,
		NodeID:        "authz-test-node",
		ClusterAddr:   clusterAddr,
		GRPCAddr:      grpcAddr,
		AdvertiseAddr: grpcAddr,
		Lifecycler: &ring.LifecyclerConfig{
			NumTokens:            128,
			ObservePeriod:        50 * time.Millisecond,
			MinReadyDuration:     0,
			UnregisterOnShutdown: true,
			RingConfig: ring.Config{
				HeartbeatPeriod:  100 * time.Millisecond,
				HeartbeatTimeout: 10 * time.Second,
			},
		},
		Registerer: prometheus.NewRegistry(),
		GRPCServerOptions: []grpc.ServerOption{
			grpc.ChainUnaryInterceptor(unaryAuthz),
			grpc.ChainStreamInterceptor(streamAuthz),
		},
	})
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	require.NoError(t, client.StartGRPCServer())

	readyCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, client.WaitReady(readyCtx))

	require.NoError(t, client.Put(context.Background(), "secret-key", []byte("secret-value"), 0))

	emptyReq, err := proto.Marshal(&clusterpb.Empty{})
	require.NoError(t, err)

	getReq, err := proto.Marshal(&pb.GetRequest{Key: "secret-key"})
	require.NoError(t, err)

	// 1. Canonical denied unary path is rejected by the authz interceptor with PermissionDenied.
	resp, err := sendRawGRPCRequest(grpcAddr, "/cache.ClusterService/GetClusterState", emptyReq)
	require.NoError(t, err)
	assert.Equal(t, codes.PermissionDenied, resp.statusCode, "canonical denied unary path must return PermissionDenied")
	assert.Empty(t, resp.body)

	// 2. Non-canonical unary path without leading slash must be rejected with Unimplemented
	// before invoking interceptors or the ClusterService handler (GO-2026-4762).
	callsBefore := unaryInterceptorCalls.Load()
	require.Equal(t, int64(1), callsBefore, "canonical denied unary path must invoke unary authz interceptor")
	resp, err = sendRawGRPCRequest(grpcAddr, "cache.ClusterService/GetClusterState", emptyReq)
	require.NoError(t, err)
	assert.Equal(t, codes.Unimplemented, resp.statusCode, "missing-leading-slash unary path must return Unimplemented, not bypass authz")
	assert.Empty(t, resp.body, "missing-leading-slash unary path must not return handler payload")
	assert.Equal(t, callsBefore, unaryInterceptorCalls.Load(), "unary interceptor must not be invoked for malformed :path")

	// 3. Canonical allowed unary path still succeeds.
	resp, err = sendRawGRPCRequest(grpcAddr, "/cache.ClusterService/GetClusterTopology", emptyReq)
	require.NoError(t, err)
	assert.Equal(t, codes.OK, resp.statusCode, "canonical allowed unary path must return OK")
	require.GreaterOrEqual(t, len(resp.body), 5)
	topoLen := int(binary.BigEndian.Uint32(resp.body[1:5]))
	require.GreaterOrEqual(t, len(resp.body)-5, topoLen)
	var topo clusterpb.ClusterTopology
	require.NoError(t, proto.Unmarshal(resp.body[5:5+topoLen], &topo))
	assert.NotEmpty(t, topo.Nodes)

	// 4. Canonical denied streaming path is rejected by the authz interceptor with PermissionDenied.
	resp, err = sendRawGRPCRequest(grpcAddr, "/cache.CacheService/Get", getReq)
	require.NoError(t, err)
	assert.Equal(t, codes.PermissionDenied, resp.statusCode, "canonical denied streaming path must return PermissionDenied")
	assert.Empty(t, resp.body)

	// 5. Non-canonical streaming path without leading slash must be rejected with Unimplemented
	// before invoking interceptors or the CacheService.Get handler (GO-2026-4762).
	streamCallsBefore := streamInterceptorCalls.Load()
	require.Equal(t, int64(1), streamCallsBefore, "canonical denied streaming path must invoke stream authz interceptor")
	resp, err = sendRawGRPCRequest(grpcAddr, "cache.CacheService/Get", getReq)
	require.NoError(t, err)
	assert.Equal(t, codes.Unimplemented, resp.statusCode, "missing-leading-slash streaming path must return Unimplemented, not bypass authz")
	assert.Empty(t, resp.body, "missing-leading-slash streaming path must not return cached value")
	assert.Equal(t, streamCallsBefore, streamInterceptorCalls.Load(), "stream interceptor must not be invoked for malformed :path")

	// 6. Canonical allowed streaming path still succeeds.
	resp, err = sendRawGRPCRequest(grpcAddr, "/cache.CacheService/GetStreamWithVersion", getReq)
	require.NoError(t, err)
	assert.Equal(t, codes.OK, resp.statusCode, "canonical allowed streaming path must return OK")
	var found bool
	var streamedData []byte
	for off := 0; off < len(resp.body); {
		require.GreaterOrEqual(t, len(resp.body)-off, 5)
		msgLen := int(binary.BigEndian.Uint32(resp.body[off+1 : off+5]))
		require.GreaterOrEqual(t, len(resp.body)-(off+5), msgLen)
		var chunk pb.GetWithVersionResponse
		require.NoError(t, proto.Unmarshal(resp.body[off+5:off+5+msgLen], &chunk))
		if chunk.Found {
			found = true
		}
		streamedData = append(streamedData, chunk.Data...)
		off += 5 + msgLen
	}
	assert.True(t, found)
	assert.Equal(t, []byte("secret-value"), streamedData)
}
