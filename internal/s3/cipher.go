package s3

import "crypto/tls"

// tlsCipherSuites is the standard library's list, used only to turn a suite
// id into a readable name for the report.
func tlsCipherSuites() []*tls.CipherSuite {
	return append(tls.CipherSuites(), tls.InsecureCipherSuites()...)
}
