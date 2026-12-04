//go:build !linux && !(windows && (amd64 || arm64))

package cpupower

func New() Meter { return None{} }
