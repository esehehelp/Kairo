//go:build windows

package provider

import (
	"encoding/binary"
	"strconv"
	"sync"

	"golang.org/x/sys/windows"
)

// Disk temperatures on Windows: a volume's physical disks
// (IOCTL_VOLUME_GET_VOLUME_DISK_EXTENTS on \\.\D:), and of each NVMe one its
// health log (IOCTL_STORAGE_QUERY_PROPERTY, protocol specific: log page 2),
// both read with no access rights, so without being an administrator. A disk
// that answers neither (behind a USB bridge, say) gives no temperature.

const (
	ioctlVolumeGetDiskExtents             = 0x00560000
	ioctlStorageQueryProperty             = 0x002D1400
	storageDeviceProtocolSpecificProperty = 50
	protocolTypeNvme                      = 3
	nvmeDataTypeLogPage                   = 2
	nvmeDataTypeIdentify                  = 1
	nvmeLogPageHealthInfo                 = 2
	nvmeIdentifyController                = 1
	protocolSpecificDataSize              = 40
)

// volumeDisks are the numbers of the physical disks volume (a drive such as
// "D:") is on.
func volumeDisks(volume string) ([]uint32, error) {
	h, err := openNoAccess(`\\.\` + volume)
	if err != nil {
		return nil, err
	}
	defer windows.CloseHandle(h)
	out := make([]byte, 8+24*16)
	var got uint32
	if err := windows.DeviceIoControl(h, ioctlVolumeGetDiskExtents, nil, 0, &out[0], uint32(len(out)), &got, nil); err != nil {
		return nil, err
	}
	n := int(binary.LittleEndian.Uint32(out[0:]))
	var disks []uint32
	for i := 0; i < n && 8+(i+1)*24 <= int(got); i++ {
		disks = append(disks, binary.LittleEndian.Uint32(out[8+i*24:]))
	}
	return disks, nil
}

func openNoAccess(path string) (windows.Handle, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, err
	}
	return windows.CreateFile(p, 0, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, 0, 0)
}

// nvmeQuery reads protocol specific data (a log page or identify data of
// length bytes) of an NVMe disk.
func nvmeQuery(h windows.Handle, dataType, value uint32, length int) ([]byte, error) {
	in := make([]byte, 8+protocolSpecificDataSize+length)
	binary.LittleEndian.PutUint32(in[0:], storageDeviceProtocolSpecificProperty)
	binary.LittleEndian.PutUint32(in[8:], protocolTypeNvme)
	binary.LittleEndian.PutUint32(in[12:], dataType)
	binary.LittleEndian.PutUint32(in[16:], value)
	binary.LittleEndian.PutUint32(in[24:], protocolSpecificDataSize)
	binary.LittleEndian.PutUint32(in[28:], uint32(length))
	out := make([]byte, len(in))
	var got uint32
	if err := windows.DeviceIoControl(h, ioctlStorageQueryProperty, &in[0], uint32(len(in)), &out[0], uint32(len(out)), &got, nil); err != nil {
		return nil, err
	}
	// the descriptor as returned: its data after the protocol specific
	// header, as long as asked for, within what was returned (a payload
	// read short, or placed in the header, is no health log)
	if int64(got) < 8+protocolSpecificDataSize || int64(got) > int64(len(out)) {
		return nil, windows.ERROR_INVALID_DATA
	}
	dataOffset := int64(binary.LittleEndian.Uint32(out[8+16:]))
	dataLength := int64(binary.LittleEndian.Uint32(out[8+20:]))
	offset := 8 + dataOffset
	if dataOffset < protocolSpecificDataSize || dataLength < int64(length) || offset+int64(length) > int64(got) {
		return nil, windows.ERROR_INVALID_DATA
	}
	return out[offset : offset+int64(length)], nil
}

// identified are the disks whose model and thresholds were read (identify:
// they do not change while the agent runs), by disk.
var identified sync.Map

// diskHealth is the health of the physical disks volume is on (its NVMe
// ones): see nvmeHealth.
func diskHealth(volume string) []DiskHealth {
	disks, err := volumeDisks(volume)
	if err != nil {
		return nil
	}
	var out []DiskHealth
	for _, n := range disks {
		h, err := openNoAccess(`\\.\PhysicalDrive` + strconv.Itoa(int(n)))
		if err != nil {
			continue
		}
		log, err := nvmeQuery(h, nvmeDataTypeLogPage, nvmeLogPageHealthInfo, 512)
		if err != nil {
			windows.CloseHandle(h)
			d := DiskHealth{Disk: "PhysicalDrive" + strconv.Itoa(int(n))}
			windowsDiskEvents(&d, n)
			if d.IOErrorsDay+d.StallsDay > 0 {
				out = append(out, d)
			}
			continue
		}
		d := nvmeHealth("PhysicalDrive"+strconv.Itoa(int(n)), log)
		if known, ok := identified.Load(d.Disk); ok {
			k := known.(DiskHealth)
			d.Model, d.WarningC, d.CriticalC = k.Model, k.WarningC, k.CriticalC
		} else if id, err := nvmeQuery(h, nvmeDataTypeIdentify, nvmeIdentifyController, 4096); err == nil {
			d.identify(id)
			identified.Store(d.Disk, d)
		}
		windows.CloseHandle(h)
		windowsDiskEvents(&d, n)
		out = append(out, d)
	}
	return out
}
