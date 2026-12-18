package thinpool

import "testing"

const lvsReport = `{
  "report": [
    {
      "lv": [
        {"vg_name":"pve", "lv_name":"data", "pool_lv":"", "lv_size":"66940387328", "data_percent":"47.15", "metadata_percent":"2.55", "lv_health_status":"", "lv_kernel_major":"252", "lv_kernel_minor":"4"},
        {"vg_name":"pve", "lv_name":"root", "pool_lv":"", "lv_size":"103079215104", "data_percent":"", "metadata_percent":"", "lv_health_status":"", "lv_kernel_major":"252", "lv_kernel_minor":"1"},
        {"vg_name":"pve", "lv_name":"containers_kairo--att--1", "pool_lv":"data", "lv_size":"400", "data_percent":"10.00", "metadata_percent":"", "lv_health_status":"", "lv_kernel_major":"252", "lv_kernel_minor":"9"},
        {"vg_name":"pve", "lv_name":"vm-100-disk-0", "pool_lv":"data", "lv_size":"200", "data_percent":"25.00", "metadata_percent":"", "lv_health_status":"", "lv_kernel_major":"252", "lv_kernel_minor":"6"},
        {"vg_name":"pve", "lv_name":"sick", "pool_lv":"", "lv_size":"1000", "data_percent":"5.00", "metadata_percent":"1.00", "lv_health_status":"metadata_read_only", "lv_kernel_major":"252", "lv_kernel_minor":"7"}
      ]
    }
  ]
}`

func TestLvssReportAnswersWhatItsOutputsDid(t *testing.T) {
	vols, err := ParseReport([]byte(lvsReport))
	if err != nil || len(vols) != 5 {
		t.Fatalf("%d volumes: %v", len(vols), err)
	}
	u, err := ReadFrom(vols, "pve/data")
	if want, _ := Parse("pve/data", "66940387328 47.15 2.55"); err != nil || u != want {
		t.Fatalf("usage %+v %v, want %+v", u, err, want)
	}
	if _, err := ReadFrom(vols, "pve/missing"); err == nil {
		t.Fatal("a pool lvs did not read answered")
	}
	if _, err := ReadFrom(vols, "data"); err == nil {
		t.Fatal("a pool not named VG/LV answered")
	}
	volumes, err := VolumesFrom(vols, "pve/data")
	if err != nil || volumes != "  containers_kairo--att--1 400 10.00\n  vm-100-disk-0 200 25.00\n" {
		t.Fatalf("volumes %q %v", volumes, err)
	}
	if got := EngineBytes(u, volumes); got != EngineBytes(u, "  containers_kairo--att--1 400 10.00\n  vm-100-disk-0 200 25.00\n") {
		t.Fatalf("engine bytes %d", got)
	}
	if h, err := HealthFrom(vols, "pve/sick"); err != nil || h != "metadata_read_only" {
		t.Fatalf("health %q %v", h, err)
	}
	if h, err := HealthFrom(vols, "pve/data"); err != nil || h != "" {
		t.Fatalf("a healthy pool %q %v", h, err)
	}
	if got := BackingFrom(vols, 252, 6); got != "pve/data" {
		t.Fatalf("a thin volume's pool %q", got)
	}
	if got := BackingFrom(vols, 252, 1); got != "" {
		t.Fatalf("a plain volume's pool %q", got)
	}
	if _, err := ParseReport([]byte("{")); err == nil {
		t.Fatal("a broken report taken")
	}
}
