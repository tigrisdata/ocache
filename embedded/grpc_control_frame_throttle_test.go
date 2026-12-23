// Copyright 2026 Tigris Data, Inc.
// SPDX-License-Identifier: Apache-2.0

package embedded

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	pb "github.com/tigrisdata/ocache/proto"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type singleConnListener struct {
	addr   net.Addr
	connCh chan net.Conn
	done   chan struct{}
	once   sync.Once
}

func newSingleConnListener(conn net.Conn) *singleConnListener {
	ch := make(chan net.Conn, 1)
	ch <- conn
	return &singleConnListener{
		addr:   conn.LocalAddr(),
		connCh: ch,
		done:   make(chan struct{}),
	}
}

func (l *singleConnListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.connCh:
		return conn, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *singleConnListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *singleConnListener) Addr() net.Addr {
	return l.addr
}

type writeNotifyConn struct {
	net.Conn
	arm    atomic.Bool
	notify chan struct{}
	once   sync.Once
}

func (c *writeNotifyConn) Write(p []byte) (int, error) {
	if c.arm.Load() {
		c.once.Do(func() { close(c.notify) })
	}
	return c.Conn.Write(p)
}

func completeHTTP2Handshake(t *testing.T, conn net.Conn) *http2.Framer {
	t.Helper()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))

	framer := http2.NewFramer(conn, conn)

	// Send client preface + initial SETTINGS concurrently with reading so
	// synchronous transports such as net.Pipe cannot deadlock if the server
	// writes its initial SETTINGS before reading the client's SETTINGS.
	writeErrCh := make(chan error, 1)
	go func() {
		if _, err := io.WriteString(conn, http2.ClientPreface); err != nil {
			writeErrCh <- err
			return
		}
		writeErrCh <- framer.WriteSettings()
	}()

	gotServerSettings := false
	gotSettingsAck := false
	for !gotServerSettings || !gotSettingsAck {
		frame, err := framer.ReadFrame()
		require.NoError(t, err)
		sf, ok := frame.(*http2.SettingsFrame)
		if !ok {
			continue
		}
		if sf.IsAck() {
			gotSettingsAck = true
		} else {
			require.NoError(t, <-writeErrCh)
			writeErrCh = nil
			require.NoError(t, framer.WriteSettingsAck())
			gotServerSettings = true
		}
	}
	if writeErrCh != nil {
		require.NoError(t, <-writeErrCh)
	}

	require.NoError(t, conn.SetDeadline(time.Time{}))
	return framer
}

func encodeInvalidContentTypeHeaders(t *testing.T, authority string, seq int, padLen int) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := hpack.NewEncoder(&buf)

	pad := bytes.Repeat([]byte{byte('a' + (seq % 26))}, padLen)
	contentType := fmt.Sprintf("text/plain;seq=%08d-%s", seq, hex.EncodeToString(pad))

	for _, hf := range []hpack.HeaderField{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: authority},
		{Name: ":path", Value: "/cache.CacheService/PutObject"},
		{Name: "content-type", Value: contentType},
	} {
		require.NoError(t, enc.WriteField(hf))
	}
	return buf.Bytes()
}

func isTimeoutError(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func TestStartGRPCServer_ThrottlesControlFramesOnStalledConnection(t *testing.T) {
	grpcPort := reserveLoopbackPort(t)
	grpcAddr := fmt.Sprintf("127.0.0.1:%d", grpcPort)

	client, err := New(&Config{
		DiskPath:   t.TempDir(),
		TTL:        time.Minute,
		GRPCAddr:   grpcAddr,
		Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	require.NoError(t, client.StartGRPCServer())
	t.Cleanup(func() {
		require.NoError(t, client.Close())
	})

	startStalledPipeServer := func(t *testing.T) (net.Conn, *http2.Framer) {
		t.Helper()
		rawServerConn, clientConn := net.Pipe()
		serverConn := &writeNotifyConn{
			Conn:   rawServerConn,
			notify: make(chan struct{}),
		}
		lis := newSingleConnListener(serverConn)

		srv := grpc.NewServer(
			grpc.MaxRecvMsgSize(128*1024*1024),
			grpc.MaxSendMsgSize(128*1024*1024),
		)
		pb.RegisterCacheServiceServer(srv, client.service)

		serveDone := make(chan struct{})
		go func() {
			defer close(serveDone)
			_ = srv.Serve(lis)
		}()

		t.Cleanup(func() {
			_ = clientConn.Close()
			_ = rawServerConn.Close()
			_ = lis.Close()
			srv.Stop()
			<-serveDone
		})

		framer := completeHTTP2Handshake(t, clientConn)

		// Arm write notification and send a single PING without reading its ACK.
		// Once loopyWriter flushes the PING ACK it blocks synchronously on the
		// unbuffered net.Pipe write, deterministically stalling server writes
		// before the control-frame flood begins.
		serverConn.arm.Store(true)
		require.NoError(t, clientConn.SetWriteDeadline(time.Now().Add(2*time.Second)))
		require.NoError(t, framer.WritePing(false, [8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
		select {
		case <-serverConn.notify:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for server loopyWriter to block on stalled pipe write")
		}

		return clientConn, framer
	}

	t.Run("StalledPipe_InvalidContentTypeHeaders", func(t *testing.T) {
		conn, framer := startStalledPipeServer(t)

		const totalFrames = 2000
		const maxThrottledFrames = 250

		sent := 0
		var writeErr error
		for i := 0; i < totalFrames; i++ {
			hdrBlock := encodeInvalidContentTypeHeaders(t, "pipe-server", i, 64)
			require.NoError(t, conn.SetWriteDeadline(time.Now().Add(200*time.Millisecond)))
			err := framer.WriteHeaders(http2.HeadersFrameParam{
				StreamID:      uint32(1 + 2*i),
				BlockFragment: hdrBlock,
				EndHeaders:    true,
				EndStream:     true,
			})
			if err != nil {
				writeErr = err
				break
			}
			sent++
		}

		if writeErr == nil {
			t.Fatalf("expected server to throttle invalid-content-type HEADERS on write-stalled connection, but all %d frames were accepted", totalFrames)
		}
		require.Truef(t, isTimeoutError(writeErr), "expected write timeout from server backpressure, got %v", writeErr)
		if sent >= maxThrottledFrames {
			t.Fatalf("expected throttling near 100-item control buffer limit, accepted %d/%d frames", sent, totalFrames)
		}
		t.Logf("invalid-content-type HEADERS throttled after %d/%d frames (%v)", sent, totalFrames, writeErr)
	})

	t.Run("StalledPipe_WindowUpdate", func(t *testing.T) {
		conn, framer := startStalledPipeServer(t)

		const totalFrames = 2000
		const maxThrottledFrames = 250

		sent := 0
		var writeErr error
		for i := 0; i < totalFrames; i++ {
			require.NoError(t, conn.SetWriteDeadline(time.Now().Add(200*time.Millisecond)))
			err := framer.WriteWindowUpdate(0, 1)
			if err != nil {
				writeErr = err
				break
			}
			sent++
		}

		if writeErr == nil {
			t.Fatalf("expected server to throttle WINDOW_UPDATE frames on write-stalled connection, but all %d frames were accepted", totalFrames)
		}
		require.Truef(t, isTimeoutError(writeErr), "expected write timeout from server backpressure, got %v", writeErr)
		if sent >= maxThrottledFrames {
			t.Fatalf("expected throttling near 100-item control buffer limit, accepted %d/%d frames", sent, totalFrames)
		}
		t.Logf("WINDOW_UPDATE throttled after %d/%d frames (%v)", sent, totalFrames, writeErr)
	})

	t.Run("RealTCP_InvalidContentTypeHeadersAndHealthyRPCs", func(t *testing.T) {
		rpcConn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = rpcConn.Close()
		})
		cacheClient := pb.NewCacheServiceClient(rpcConn)

		beforeCtx, beforeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer beforeCancel()

		putResp, err := cacheClient.PutObject(beforeCtx, &pb.PutRequest{
			Key:  "control-frame-throttle-before",
			Data: []byte("healthy-before"),
		})
		require.NoError(t, err)
		require.True(t, putResp.GetSuccess())

		stalledConn, err := net.DialTimeout("tcp", grpcAddr, 5*time.Second)
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = stalledConn.Close()
		})
		if tc, ok := stalledConn.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(4096)
			_ = tc.SetWriteBuffer(4096)
		}

		framer := completeHTTP2Handshake(t, stalledConn)

		// Each unique 4 KiB invalid content-type prevents HPACK compression so
		// the TCP send buffer fills quickly even on large loopback buffers.
		const totalFrames = 8000
		sent := 0
		var writeErr error
		for i := 0; i < totalFrames; i++ {
			hdrBlock := encodeInvalidContentTypeHeaders(t, grpcAddr, i, 2048)
			require.NoError(t, stalledConn.SetWriteDeadline(time.Now().Add(250*time.Millisecond)))
			err := framer.WriteHeaders(http2.HeadersFrameParam{
				StreamID:      uint32(1 + 2*i),
				BlockFragment: hdrBlock,
				EndHeaders:    true,
				EndStream:     true,
			})
			if err != nil {
				writeErr = err
				break
			}
			sent++
		}

		if writeErr == nil {
			t.Fatalf("expected StartGRPCServer TCP listener to throttle invalid-content-type HEADERS on stalled connection, but all %d frames were accepted", totalFrames)
		}
		require.Truef(t, isTimeoutError(writeErr), "expected write timeout from server backpressure, got %v", writeErr)
		t.Logf("StartGRPCServer TCP listener throttled after %d/%d frames (%v)", sent, totalFrames, writeErr)

		// Normal cache RPCs on a separate connection must continue to succeed
		// while the stalled peer remains connected.
		afterCtx, afterCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer afterCancel()

		putAfter, err := cacheClient.PutObject(afterCtx, &pb.PutRequest{
			Key:  "control-frame-throttle-after",
			Data: []byte("healthy-after"),
		})
		require.NoError(t, err)
		require.True(t, putAfter.GetSuccess())

		getAfter, err := cacheClient.GetObjectWithVersion(afterCtx, &pb.GetRequest{
			Key: "control-frame-throttle-after",
		})
		require.NoError(t, err)
		require.True(t, getAfter.GetFound())
		require.Equal(t, []byte("healthy-after"), getAfter.GetData())
	})
}
