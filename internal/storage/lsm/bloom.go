package lsm

import (
	"encoding/binary"
	"fmt"
)

type bloomFilter struct {
	bits      []byte
	numHashes int
	numBits   uint32
}

func bloomHash(key []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range key {
		h ^= uint64(c)
		h *= prime64
	}
	return h
}

func newBloomFilter(hashes []uint64, bitsPerKey int) *bloomFilter {
	if bitsPerKey < 1 {
		bitsPerKey = 1
	}
	if bitsPerKey > 64 {
		bitsPerKey = 64
	}
	if len(hashes) == 0 {
		return &bloomFilter{numHashes: 1}
	}
	numBits := uint32(len(hashes) * bitsPerKey)
	if numBits < 64 {
		numBits = 64
	}
	numBits = (numBits + 7) / 8 * 8
	numHashes := int(float64(bitsPerKey) * 0.69)
	if numHashes < 1 {
		numHashes = 1
	}
	if numHashes > 30 {
		numHashes = 30
	}
	b := &bloomFilter{
		bits:      make([]byte, numBits/8),
		numHashes: numHashes,
		numBits:   numBits,
	}
	for _, h := range hashes {
		b.addHash(h)
	}
	return b
}

func (b *bloomFilter) addHash(h uint64) {
	if b.numBits == 0 {
		return
	}
	delta := h >> 33
	if delta == 0 {
		delta = 1
	}
	for i := 0; i < b.numHashes; i++ {
		bit := (h + uint64(i)*delta) % uint64(b.numBits)
		b.bits[bit/8] |= 1 << (bit % 8)
	}
}

func (b *bloomFilter) mayContain(key []byte) bool {
	if b == nil || b.numBits == 0 {
		return false
	}
	h := bloomHash(key)
	delta := h >> 33
	if delta == 0 {
		delta = 1
	}
	for i := 0; i < b.numHashes; i++ {
		bit := (h + uint64(i)*delta) % uint64(b.numBits)
		if b.bits[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

func (b *bloomFilter) encode() []byte {
	out := make([]byte, 8+len(b.bits))
	binary.BigEndian.PutUint32(out[:4], b.numBits)
	binary.BigEndian.PutUint32(out[4:8], uint32(b.numHashes))
	copy(out[8:], b.bits)
	return out
}

func decodeBloom(data []byte) (*bloomFilter, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("%w: short bloom header", ErrCorruption)
	}
	numBits := binary.BigEndian.Uint32(data[:4])
	numHashes := binary.BigEndian.Uint32(data[4:8])
	if numBits%8 != 0 || int(numBits)/8 != len(data)-8 {
		return nil, fmt.Errorf("%w: invalid bloom size", ErrCorruption)
	}
	if numHashes == 0 {
		return nil, fmt.Errorf("%w: invalid bloom hash count", ErrCorruption)
	}
	return &bloomFilter{
		bits:      cloneBytes(data[8:]),
		numHashes: int(numHashes),
		numBits:   numBits,
	}, nil
}
