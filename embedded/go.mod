module github.com/tigrisdata/ocache/embedded

go 1.25.0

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
	golang.org/x/net v0.58.0
	google.golang.org/grpc v1.83.2
	google.golang.org/protobuf v1.36.11
)

require (
	golang.org/x/sys v0.47.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260526163538-3dc84a4a5aaa // indirect
)
