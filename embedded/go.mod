module github.com/tigrisdata/ocache/embedded

go 1.24.2

require (
	github.com/prometheus/client_golang v1.23.2
	github.com/rs/zerolog v1.34.0
	github.com/stretchr/testify v1.11.1
	github.com/tigrisdata/ocache/client v1.1.0
	github.com/tigrisdata/ocache/common v1.1.0
	github.com/tigrisdata/ocache/coordinator v1.1.0
	github.com/tigrisdata/ocache/proto v1.1.0
	github.com/tigrisdata/ocache/server v1.1.0
	github.com/tigrisdata/ocache/storage v1.1.0
	golang.org/x/net v0.48.0
	google.golang.org/grpc v1.79.3
	google.golang.org/protobuf v1.36.10
)

require (
	golang.org/x/sys v0.39.0 // indirect
	golang.org/x/text v0.32.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20251202230838-ff82c1b0f217 // indirect
)
