// Package fastcbor reads the CBOR records Juno stores into Go values in one pass. It plans a reader
// from each Go type the first time the type is read, and the reader uses a Cursor to read.
//
// It reads structs by their wire field names and interfaces by the registered tag of their
// concrete type. Self-decoding types can implement UnmarshalCBOR or UnmarshalBinary.
// On a decoding error the caller can retry with another decoder, which UnmarshalWithFallback and
// UnmarshalFirstWithFallback do with cbor.Unmarshal.
//
// A reader never keeps a reference to the input and writes only the destination, which must be the
// zero value. It counts nesting to a fixed limit and never allocates more than the input can back.
package fastcbor

import (
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/NethermindEth/juno/utils/cbor"
	"github.com/NethermindEth/juno/utils/log"
	"go.uber.org/zap"
)

var (
	ErrUnsupported    = errors.New("fastcbor: unsupported")
	ErrExtraneousData = errors.New("fastcbor: extraneous data")
)

// Unmarshal reads data, which holds one item, into dst, which must be the zero value. On an error
// dst holds no partial value, and a dst that was not zero is left as it was.
func Unmarshal[T any](data []byte, dst *T) error {
	rest, err := UnmarshalFirst(data, dst)
	if err == nil && len(rest) != 0 {
		*dst = *new(T)
		return fmt.Errorf("%w: %d bytes", ErrExtraneousData, len(rest))
	}
	return err
}

// UnmarshalFirst reads the first item of data into dst, which must be the zero value, and returns
// the bytes after it. On an error dst holds no partial value, and a dst that was not zero is left
// as it was.
func UnmarshalFirst[T any](data []byte, dst *T) ([]byte, error) {
	if dst == nil {
		return nil, fmt.Errorf("%w: the destination is nil", ErrUnsupported)
	}
	if !isZero(dst) {
		// The readers assume a zero value, as other decoders merge into one that is not.
		return nil, fmt.Errorf("%w: the destination is not the zero value", ErrUnsupported)
	}
	read, err := readerFor(reflect.TypeFor[T]())
	if read == nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsupported, err)
	}
	rest, err := read(data, unsafe.Pointer(dst))
	if err != nil {
		*dst = *new(T)
		return nil, err
	}
	return rest, nil
}

// UnmarshalWithFallback reads one record using the configured decoder and rejects trailing bytes.
func UnmarshalWithFallback[T any](data []byte, v *T) error {
	logger := fallbackLogger.Load()
	if logger == nil {
		return cbor.Unmarshal(data, v)
	}
	err := Unmarshal(data, v)
	if err == nil || errors.Is(err, ErrExtraneousData) {
		return err
	}
	warnFallback[T](*logger, err)
	return cbor.Unmarshal(data, v)
}

// UnmarshalFirstWithFallback reads the first record using the configured decoder and returns the
// remaining bytes.
func UnmarshalFirstWithFallback[T any](data []byte, v *T) ([]byte, error) {
	logger := fallbackLogger.Load()
	if logger == nil {
		return cbor.UnmarshalFirst(data, v)
	}
	rest, err := UnmarshalFirst(data, v)
	if err == nil {
		return rest, nil
	}
	warnFallback[T](*logger, err)
	return cbor.UnmarshalFirst(data, v)
}

var fallbackLogger atomic.Pointer[log.StructuredLogger]

// ConfigureFastReads sets the process-wide decoder mode at startup. When disabled,
// UnmarshalWithFallback and UnmarshalFirstWithFallback use fxamacker directly. When enabled,
// the supplied logger reports sampled fallbacks.
// todo(danielntmd): It reports errors only, not a wrong value returned without one.
func ConfigureFastReads(enabled bool, l log.StructuredLogger) {
	if !enabled {
		fallbackLogger.Store(nil)
		return
	}

	const (
		interval   = time.Minute
		first      = 5
		thereafter = 100
	)
	l = log.Sampled(l, interval, first, thereafter)
	fallbackLogger.Store(&l)
}

func warnFallback[T any](l log.StructuredLogger, err error) {
	if l != nil {
		l.Warn("cbor: fastcbor failed, decoding with fxamacker",
			zap.String("type", reflect.TypeFor[T]().String()), zap.Error(err))
	}
}

// isZero reports whether the value dst points to is the zero value. A struct{ A uint64 }{} and an
// empty string are, and a struct{ A uint64 }{9} and a non-nil empty slice are not.
func isZero[T any](dst *T) bool {
	size, base := unsafe.Sizeof(*dst), unsafe.Pointer(dst)
	step := uintptr(1)
	if unsafe.Alignof(*dst) >= 8 {
		step = 8
	}
	zero := true
	for i := uintptr(0); zero && i+step <= size; i += step {
		if step == 8 {
			zero = *(*uint64)(unsafe.Add(base, i)) == 0
		} else {
			zero = *(*byte)(unsafe.Add(base, i)) == 0
		}
	}
	for i := size &^ (step - 1); zero && i < size; i++ {
		zero = *(*byte)(unsafe.Add(base, i)) == 0
	}
	return zero || reflect.ValueOf(dst).Elem().IsZero()
}
