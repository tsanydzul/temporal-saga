.PHONY: test vet lint cover

test:
	go test -v -race ./...

vet:
	go vet ./...

lint:
	go run go.temporal.io/sdk/contrib/tools/workflowcheck@latest ./...

cover:
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out
