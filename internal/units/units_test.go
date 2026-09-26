package units

import "testing"

func TestParseSize(t *testing.T) {
	cases := map[string]int64{"512": 512 * KiB, "64k": 64 * KiB, "4m": 4 * MiB, "1G": GiB,
		"1.5g": 3 * GiB / 2, "16M": 16 * MiB, "4096b": 4096, "2t": 2 * TiB, "8KiB": 8 * KiB, "3MB": 3 * MiB}
	for in, want := range cases {
		got, err := ParseSize(in, KiB)
		if err != nil || got != want {
			t.Errorf("ParseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "abc", "-4k", "1x"} {
		if _, err := ParseSize(bad, KiB); err == nil {
			t.Errorf("ParseSize(%q) should fail", bad)
		}
	}
	if Short(64*KiB) != "64K" || Short(512*MiB) != "512M" || Short(2*GiB) != "2G" {
		t.Error("Short formatting")
	}
}
