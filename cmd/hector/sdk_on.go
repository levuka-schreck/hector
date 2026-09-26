//go:build sdk

package main

import "hector/internal/s3"

// newSDKClient is available in builds made with -tags sdk.
func newSDKClient(cfg s3.Config) (s3.Client, error) { return s3.NewSDK(cfg) }
