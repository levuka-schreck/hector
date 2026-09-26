//go:build !sdk

package main

import (
	"fmt"

	"hector/internal/s3"
)

// newSDKClient is a stub in the default build. The AWS SDK is a large
// dependency tree, so it is opt-in: the ordinary binary stays
// dependency-free and static, and --client sdk needs a build that asked
// for it.
func newSDKClient(s3.Config) (s3.Client, error) {
	return nil, fmt.Errorf("this binary has no SDK backend; rebuild with ./build.sh --with-sdk, or use --client raw")
}
