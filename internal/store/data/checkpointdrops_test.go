package data

import "testing"

func TestACheckpointsFileIsFoundInItsRunsOutput(t *testing.T) {
	dirs := []string{`D:\kairo\outputs\exe_1`, "/srv/kairo/outputs/exe_1"}
	for _, c := range []struct {
		ref, file string
		ok        bool
	}{
		{"/kairo/output/ckpt/step_1.pt", "ckpt/step_1.pt", true},
		{"/kairo/output/ckpt//step_1/", "ckpt/step_1", true},
		{"/kairo/output/", "", false},
		{"/kairo/output", "", false},
		{"/kairo/output/../scratch/x", "", false},
		{"/kairo/outputs/x", "", false},
		{"/kairo/scratch/ckpt.pt", "", false},
		{`D:\kairo\outputs\exe_1\ckpt\step_2.pt`, "ckpt/step_2.pt", true},
		{`d:/KAIRO/outputs/exe_1/Ckpt/Step_2.pt`, "Ckpt/Step_2.pt", true},
		{`D:\kairo\outputs\exe_1`, "", false},
		{`D:\kairo\outputs\exe_10\ckpt.pt`, "", false},
		{"/srv/kairo/outputs/exe_1/ckpt/a", "ckpt/a", true},
		{"/srv/kairo/outputs/exe_1/../exe_2/a", "", false},
		{`E:\ckpt\step_3.pt`, "", false},
	} {
		file, ok := CheckpointFile(c.ref, dirs)
		if file != c.file || ok != c.ok {
			t.Errorf("%q: %q %v, want %q %v", c.ref, file, ok, c.file, c.ok)
		}
	}
	for _, c := range []struct {
		file string
		kept []string
		want bool
	}{
		{"ckpt/a", []string{"ckpt/a"}, true},
		{"ckpt", []string{"ckpt/a"}, true},
		{"ckpt/a/model.bin", []string{"ckpt/a"}, true},
		{"ckpt/a", []string{"ckpt/ab", "ckpt/b"}, false},
	} {
		if got := sharesFile(c.file, c.kept); got != c.want {
			t.Errorf("%q against %v: %v", c.file, c.kept, got)
		}
	}
}
