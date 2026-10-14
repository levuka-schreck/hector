package s3

import "strings"

// Storage classes are a profile's fourth axis. They are a run-time setting
// rather than a client-wide one because an endpoint's tiers are exactly the
// sort of thing worth sweeping: the same object written to STANDARD and to
// STANDARD_IA is two different measurements of the same endpoint.
//
// The names here are AWS's. Any other string is passed through untouched,
// because S3-compatible endpoints define their own tiers and a profiler has
// no business refusing one it has not heard of.

// Opts are the per-operation settings that vary across a profile's grid
// rather than across the whole run. It is a struct so that adding the next
// one does not change every call site again.
type Opts struct {
	// StorageClass goes out as x-amz-storage-class on the operations that
	// accept it: PUT, the create of a multipart upload, and COPY. Empty
	// means the header is omitted and the bucket's default applies.
	StorageClass string
}

// AWS's storage classes, in order from hottest to coldest. The order is
// what a report plots along the axis: alphabetical would put DEEP_ARCHIVE
// first and tell a reader nothing.
var KnownClasses = []string{
	"STANDARD",
	"EXPRESS_ONEZONE",
	"REDUCED_REDUNDANCY",
	"INTELLIGENT_TIERING",
	"STANDARD_IA",
	"ONEZONE_IA",
	"GLACIER_IR",
	"GLACIER",
	"DEEP_ARCHIVE",
}

// ClassRank orders a class for display. Unknown classes -- which is what an
// S3-compatible endpoint's own tiers will be -- sort after the known ones,
// keeping their relative order stable.
func ClassRank(class string) int {
	for i, c := range KnownClasses {
		if strings.EqualFold(class, c) {
			return i
		}
	}
	return len(KnownClasses)
}

// Archive reports whether objects in this class need restoring before they
// can be read. A GET against one fails with InvalidObjectState, so a
// profile that writes to an archive tier and then reads it back measures
// nothing but the error path.
//
// GLACIER_IR is deliberately not in this set: instant retrieval reads like
// any other class, which is the whole point of it.
func Archive(class string) bool {
	switch strings.ToUpper(strings.TrimSpace(class)) {
	case "GLACIER", "DEEP_ARCHIVE":
		return true
	}
	return false
}

// MinBillableDays is the shortest period a class is billed for, whatever
// the object's real lifetime. A profile writes objects and deletes them
// minutes later, so for these classes the bill is for the minimum, not for
// the minutes. Zero means there is no minimum.
func MinBillableDays(class string) int {
	switch strings.ToUpper(strings.TrimSpace(class)) {
	case "STANDARD_IA", "ONEZONE_IA", "GLACIER_IR":
		return 30
	case "GLACIER":
		return 90
	case "DEEP_ARCHIVE":
		return 180
	}
	return 0
}

// MinBillableBytes is the object size a class bills for at minimum. An
// IA-class profile of 4 KiB objects is billed as though every one were
// 128 KiB, which changes what the numbers cost rather than what they say.
func MinBillableBytes(class string) int64 {
	switch strings.ToUpper(strings.TrimSpace(class)) {
	case "STANDARD_IA", "ONEZONE_IA", "GLACIER_IR", "GLACIER", "DEEP_ARCHIVE":
		return 128 << 10
	}
	return 0
}

// KnownClass reports whether this is a class AWS defines.
func KnownClass(class string) bool {
	return ClassRank(class) < len(KnownClasses)
}

// NormalizeClass upper-cases a class the way S3 expects, leaving an empty
// value empty. It does not reject anything: an endpoint's own tier name is
// its business.
func NormalizeClass(class string) string {
	return strings.ToUpper(strings.TrimSpace(class))
}
