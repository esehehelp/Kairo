package bench

import (
	"math"
	"math/bits"
)

type histogram struct {
	counts   [histogramBuckets]uint64
	count    uint64
	sum      float64
	min, max uint64
}

const (
	histogramSubBits = 7
	histogramSub     = 1 << histogramSubBits
	histogramBuckets = histogramSub + (64-histogramSubBits)*histogramSub
)

func bucketOf(v uint64) int {
	if v < histogramSub {
		return int(v)
	}
	msb := bits.Len64(v) - 1
	shift := msb - histogramSubBits
	sub := int(v>>shift) - histogramSub
	return histogramSub + shift*histogramSub + sub
}

func bucketRange(i int) (low, width uint64) {
	if i < histogramSub {
		return uint64(i), 1
	}
	shift := (i - histogramSub) / histogramSub
	sub := (i - histogramSub) % histogramSub
	return uint64(histogramSub+sub) << shift, 1 << shift
}

func (h *histogram) record(v uint64) {
	h.counts[bucketOf(v)]++
	if h.count == 0 || v < h.min {
		h.min = v
	}
	if v > h.max {
		h.max = v
	}
	h.count++
	h.sum += float64(v)
}

func (h *histogram) merge(o *histogram) {
	if o.count == 0 {
		return
	}
	for i, c := range o.counts {
		h.counts[i] += c
	}
	if h.count == 0 || o.min < h.min {
		h.min = o.min
	}
	h.max = max(h.max, o.max)
	h.count += o.count
	h.sum += o.sum
}

func (h *histogram) reset() { *h = histogram{} }

func (h *histogram) quantile(q float64) uint64 {
	if h.count == 0 {
		return 0
	}
	rank := max(uint64(math.Ceil(q*float64(h.count))), 1)
	var seen uint64
	for i, c := range h.counts {
		seen += c
		if seen >= rank {
			low, width := bucketRange(i)
			return min(max(low+(width-1)/2, h.min), h.max)
		}
	}
	return h.max
}

type latencySummary struct {
	Count  uint64 `json:"count"`
	MinNS  uint64 `json:"min_ns"`
	MeanNS uint64 `json:"mean_ns"`
	P50NS  uint64 `json:"p50_ns"`
	P99NS  uint64 `json:"p99_ns"`
	P999NS uint64 `json:"p999_ns"`
	MaxNS  uint64 `json:"max_ns"`
}

func (h *histogram) summary() *latencySummary {
	if h.count == 0 {
		return nil
	}
	return &latencySummary{
		Count:  h.count,
		MinNS:  h.min,
		MeanNS: uint64(math.Round(h.sum / float64(h.count))),
		P50NS:  h.quantile(0.5),
		P99NS:  h.quantile(0.99),
		P999NS: h.quantile(0.999),
		MaxNS:  h.max,
	}
}
