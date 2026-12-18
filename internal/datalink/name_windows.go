package datalink

import "unicode/utf16"

const interfaceNameRule = "on Windows an adapter's Name, at most 256 characters"

func interfaceNameFits(name string) bool {
	return len(utf16.Encode([]rune(name))) <= 256
}
