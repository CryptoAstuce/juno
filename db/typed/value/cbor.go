package value

import (
	"github.com/NethermindEth/juno/utils/cbor"
	"github.com/NethermindEth/juno/utils/cbor/fastcbor"
)

type cborSerializer[V any] struct{}

func (cborSerializer[V]) Marshal(value *V) ([]byte, error) {
	return cbor.Marshal(value)
}

func (cborSerializer[V]) Unmarshal(data []byte, value *V) error {
	return cbor.Unmarshal(data, value)
}

type fastCborSerializer[V any] struct{}

func (fastCborSerializer[V]) Marshal(value *V) ([]byte, error) {
	return cbor.Marshal(value)
}

func (fastCborSerializer[V]) Unmarshal(data []byte, value *V) error {
	return fastcbor.UnmarshalWithFallback(data, value)
}
