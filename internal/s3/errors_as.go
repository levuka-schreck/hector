package s3

import "errors"

// errorsAs is errors.As with the generic signature the SDK backend wants.
func errorsAs(err error, target any) bool { return errors.As(err, target) }
