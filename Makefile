.PHONY: migrate run test test-integration lint fmt generate test-mutation

-include .env
-include .env.local
export

migrate:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" up

run:
	go run ./cmd/trip-service

test:
	@set -eu; coverage=$$(mktemp); trap 'rm -f "$$coverage"' EXIT; \
	go test -race -count=2 -tags=integration -coverprofile="$$coverage" ./...; \
	go tool cover -func="$$coverage"

test-integration:
	go test -race -count=2 -tags=integration ./...

test-mutation:
	go tool gremlins unleash . --workers 2 \
	  -E '(^|/)(cmd|config|consumer|container|gateway|generated|grpc|http|infra|model|repository|worker)/' \
	  -E 'enums.enum.go' -S lc

fmt:
	golangci-lint fmt

lint:
	golangci-lint run ./...

generate:
	go tool oapi-codegen \
      -generate types,chi-server \
      -package api \
      -include-operation-ids createTrip,getTrip,finishTrip,createTripPosition,listTripPositions,health,ready \
      -o internal/generated/api.gen.go \
      contracts/openapi/trip-service.openapi.yaml
	protoc \
	  --plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" \
	  --plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" \
	  --go_out=internal/generated --go_opt=paths=source_relative \
	  --go_opt=Mpush/v1/push.proto=github.com/Gtollm/TripGO/internal/generated/push/v1\;pushv1 \
	  --go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
	  --go-grpc_opt=Mpush/v1/push.proto=github.com/Gtollm/TripGO/internal/generated/push/v1\;pushv1 \
	  -I contracts/proto \
	  contracts/proto/trip/v1/trip_service.proto \
	  contracts/proto/push/v1/push.proto
	go generate ./internal/...
