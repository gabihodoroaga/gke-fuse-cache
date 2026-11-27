package config

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	KiB ByteSize = 1024
	MiB ByteSize = 1024 * KiB
	GiB ByteSize = 1024 * MiB
	TiB ByteSize = 1024 * GiB

	KB ByteSize = 1000
	MB ByteSize = 1000 * KB
	GB ByteSize = 1000 * MB
	TB ByteSize = 1000 * GB
)

// ByteSize represents a non-negative byte quantity that parses human-readable
// suffixes (B, KB, KiB, MB, MiB, GB, GiB, TB, TiB) as well as raw integers.
type ByteSize int64

// ParseByteSize parses a human-readable size string (e.g. "128MiB", "1GB", "1048576").
func ParseByteSize(raw string) (ByteSize, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty byte size")
	}
	if strings.HasPrefix(s, "-") {
		return 0, fmt.Errorf("byte size must be non-negative: %q", raw)
	}

	idx := 0
	for idx < len(s) && (s[idx] >= '0' && s[idx] <= '9') {
		idx++
	}
	if idx == 0 {
		return 0, fmt.Errorf("invalid byte size %q", raw)
	}

	num, err := strconv.ParseInt(s[:idx], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid byte size number in %q: %w", raw, err)
	}

	unit := strings.ToUpper(strings.TrimSpace(s[idx:]))
	var mult int64
	switch unit {
	case "", "B":
		mult = 1
	case "K", "KB":
		mult = int64(KB)
	case "KI", "KIB":
		mult = int64(KiB)
	case "M", "MB":
		mult = int64(MB)
	case "MI", "MIB":
		mult = int64(MiB)
	case "G", "GB":
		mult = int64(GB)
	case "GI", "GIB":
		mult = int64(GiB)
	case "T", "TB":
		mult = int64(TB)
	case "TI", "TIB":
		mult = int64(TiB)
	default:
		return 0, fmt.Errorf("unknown byte size unit %q in %q", unit, raw)
	}

	if num > 0 && mult > (1<<63-1)/num {
		return 0, fmt.Errorf("byte size overflow in %q", raw)
	}
	return ByteSize(num * mult), nil
}

func (b ByteSize) String() string {
	switch {
	case b >= GiB && b%GiB == 0:
		return fmt.Sprintf("%dGiB", b/GiB)
	case b >= MiB && b%MiB == 0:
		return fmt.Sprintf("%dMiB", b/MiB)
	case b >= KiB && b%KiB == 0:
		return fmt.Sprintf("%dKiB", b/KiB)
	default:
		return fmt.Sprintf("%dB", b)
	}
}

func (b *ByteSize) Set(val string) error {
	parsed, err := ParseByteSize(val)
	if err != nil {
		return err
	}
	*b = parsed
	return nil
}

func (b *ByteSize) UnmarshalText(text []byte) error {
	return b.Set(string(text))
}

func (b ByteSize) MarshalText() ([]byte, error) {
	return []byte(b.String()), nil
}
