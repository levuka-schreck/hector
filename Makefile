# Convenience wrapper. build.sh does the work, and sets up Go if needed.
.PHONY: all build cross quick test clean
all build: ; ./build.sh
cross: ; ./build.sh --cross
quick: ; ./build.sh --no-test
test: ; go test ./...
clean: ; rm -rf bin
