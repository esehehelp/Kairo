package loader

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/bits"
)

type splitMix64 struct{ state uint64 }

func (r *splitMix64) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *splitMix64) below(n uint64) uint64 {
	hi, lo := bits.Mul64(r.next(), n)
	if lo < n {
		threshold := -n % n
		for lo < threshold {
			hi, lo = bits.Mul64(r.next(), n)
		}
	}
	return hi
}

func seedOf(seed uint64, purpose string, numbers ...uint64) uint64 {
	h := sha256.New()
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], seed)
	h.Write(b[:])
	h.Write([]byte(purpose))
	for _, n := range numbers {
		binary.LittleEndian.PutUint64(b[:], n)
		h.Write(b[:])
	}
	return binary.LittleEndian.Uint64(h.Sum(nil))
}

func permutation(n int, seed uint64) []int {
	p := make([]int, n)
	for i := range p {
		p[i] = i
	}
	r := splitMix64{state: seed}
	for i := n - 1; i > 0; i-- {
		j := int(r.below(uint64(i + 1)))
		p[i], p[j] = p[j], p[i]
	}
	return p
}

const OrderVersion = 1

const maxMixPeriod = 1 << 16

const maxMixTable = 1 << 20

type mixer struct {
	pattern []int
	counts  [][]int64
	weights []int64
}

func CheckMix(weights []int) error {
	if len(weights) == 0 {
		return fmt.Errorf("a stream has at least one source")
	}
	total := 0
	for i, w := range weights {
		if w < 1 || w > maxMixPeriod {
			return fmt.Errorf("source %d has weight %d: a weight is from 1 to %d", i, w, maxMixPeriod)
		}
		total += w
	}
	if total > maxMixPeriod {
		return fmt.Errorf("the weights add up to %d: at most %d (scale them down)", total, maxMixPeriod)
	}
	if total*len(weights) > maxMixTable {
		return fmt.Errorf("%d sources whose weights add up to %d: the total times the number of sources is at most %d (smaller weights, or fewer sources)", len(weights), total, maxMixTable)
	}
	return nil
}

func newMixer(weights []int) (*mixer, error) {
	if err := CheckMix(weights); err != nil {
		return nil, err
	}
	total := 0
	for _, w := range weights {
		total += w
	}
	m := &mixer{pattern: make([]int, total), counts: make([][]int64, total+1), weights: make([]int64, len(weights))}
	credit := make([]int, len(weights))
	m.counts[0] = make([]int64, len(weights))
	for i := 0; i < total; i++ {
		best := 0
		for s, w := range weights {
			credit[s] += w
			if credit[s] > credit[best] {
				best = s
			}
		}
		credit[best] -= total
		m.pattern[i] = best
		m.counts[i+1] = append([]int64(nil), m.counts[i]...)
		m.counts[i+1][best]++
	}
	for s, w := range weights {
		m.weights[s] = int64(w)
	}
	return m, nil
}

func MixCounts(weights []int, n int64) ([]int64, error) {
	m, err := newMixer(weights)
	if err != nil {
		return nil, err
	}
	return m.before(n), nil
}

func (m *mixer) source(n int64) int { return m.pattern[n%int64(len(m.pattern))] }

func (m *mixer) before(n int64) []int64 {
	period := int64(len(m.pattern))
	cycles, rest := n/period, n%period
	out := make([]int64, len(m.weights))
	for s, w := range m.weights {
		out[s] = cycles*w + m.counts[rest][s]
	}
	return out
}
