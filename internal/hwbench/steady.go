package hwbench

import "math"

const (
	SteadyTemperatureSlope = 0.5
	SteadyRateSlope        = 0.005
)

type steadySample struct {
	at, rate    float64
	temperature *float64
}

type Steady struct {
	Window  float64
	samples []steadySample
}

func (s *Steady) Add(at float64, temperature *float64, rate float64) {
	s.samples = append(s.samples, steadySample{at: at, rate: rate, temperature: temperature})
}

func (s *Steady) Reached() bool {
	if len(s.samples) < 3 {
		return false
	}
	last := s.samples[len(s.samples)-1].at
	var window []steadySample
	for _, x := range s.samples {
		if x.at >= last-s.Window {
			window = append(window, x)
		}
	}
	first := s.samples[0].at
	if last-first < s.Window || len(window) < 3 {
		return false
	}
	withTemperature := true
	for _, x := range window {
		withTemperature = withTemperature && x.temperature != nil
	}
	ts := make([]float64, len(window))
	ys := make([]float64, len(window))
	for i, x := range window {
		ts[i] = x.at
		if withTemperature {
			ys[i] = *x.temperature
		} else {
			ys[i] = x.rate
		}
	}
	perMinute := slope(ts, ys) * 60
	if withTemperature {
		return math.Abs(perMinute) < SteadyTemperatureSlope
	}
	m := mean(ys)
	return m > 0 && math.Abs(perMinute)/m < SteadyRateSlope
}

func slope(ts, ys []float64) float64 {
	mt, my := mean(ts), mean(ys)
	var num, den float64
	for i := range ts {
		num += (ts[i] - mt) * (ys[i] - my)
		den += (ts[i] - mt) * (ts[i] - mt)
	}
	if den == 0 {
		return 0
	}
	return num / den
}
