.PHONY: test benchmark clean deps fmt vet lint profile-cpu profile-mem check-escape

# Go parameters
GOCMD=go
GOCLEAN=$(GOCMD) clean
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get
GOMOD=$(GOCMD) mod
GOFMT=$(GOCMD) fmt
GOVET=$(GOCMD) vet

all: test

test:
	$(GOTEST) -v ./...

benchmark:
	$(GOTEST) -bench=. -benchmem

clean:
	$(GOCLEAN)

deps:
	$(GOMOD) download
	$(GOMOD) tidy

# Format code
fmt:
	$(GOFMT) ./...

# Vet code
vet:
	$(GOVET) ./...

# Profile CPU usage
profile-cpu:
	$(GOCMD) test -cpuprofile=cpu.prof -bench .

# Profile memory usage  
profile-mem:
	$(GOCMD) test -memprofile=mem.prof -bench .

# Check for potential optimizations
check-escape:
	$(GOCMD) build -gcflags="-m" .

# Lint and format
lint: fmt vet