package main

import "strings"

func keepsOwners(filesystem string) bool {
	switch strings.ToUpper(filesystem) {
	case "FAT", "FAT12", "FAT16", "FAT32", "EXFAT":
		return false
	}
	return true
}
