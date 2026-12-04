package cpupower

func New() Meter { return &RAPL{} }
