//go:build !(windows && (amd64 || arm64))

package provider

type wslcVRAM struct{}

func (*wslcVRAM) read() (map[string]int64, error) { return nil, nil }
