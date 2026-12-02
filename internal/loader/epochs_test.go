package loader

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

func itemText(it string) string { return it[strings.Index(it, ":")+1:] }

func TestAStageAskingForInfoIsToldEachRecordsSourceAndEpoch(t *testing.T) {
	spec, dir := testData(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	plain := Stage{Argv: []string{exe}, Env: []string{"KAIRO_LOADER_TEST_STAGE=1"}, Workers: 2}
	told := Stage{Argv: []string{exe}, Env: []string{"KAIRO_LOADER_TEST_STAGE=1", "KAIRO_LOADER_TEST_INFO=1"}, Workers: 3, Info: true}
	for _, weightBy := range []string{"", WeightByOutput} {
		for _, stages := range [][]Stage{{told}, {plain, told}} {
			s := spec
			s.WeightBy, s.Stages = weightBy, stages
			epochs := map[string]map[int64]bool{}
			for _, rank := range collect(t, s, dir, 2, nil) {
				for _, it := range rank {
					text := itemText(it)
					cut := strings.LastIndex(text, " ")
					var info recordInfo
					if cut < 0 || json.Unmarshal([]byte(text[:cut]), &info) != nil {
						t.Fatalf("%q: no info before the record", text)
					}
					rec := text[cut+1:]
					if info.Source != strings.ToLower(rec[:1]) {
						t.Fatalf("%q told of source %s", rec, info.Source)
					}
					if epochs[rec] == nil {
						epochs[rec] = map[int64]bool{}
					}
					epochs[rec][info.Epoch] = true
				}
			}
			if len(epochs) == 0 {
				t.Fatal("nothing came through the stages")
			}
			for rec, seen := range epochs {
				for e := range int64(len(seen)) {
					if !seen[e] {
						t.Fatalf("weight_by %q, %d stages: %s seen in epochs %v", weightBy, len(stages), rec, seen)
					}
				}
				if strings.HasPrefix(rec, "A") && len(seen) != 2 {
					t.Fatalf("weight_by %q: %s of the first source seen in epochs %v, not its 2", weightBy, rec, seen)
				}
			}
		}
	}
}

func TestASourcesOwnEpochsEndTheStream(t *testing.T) {
	spec, dir := testData(t)
	for _, weightBy := range []string{"", WeightByOutput} {
		for _, c := range []struct {
			streamEpochs int64
			own          [2]int64
			once         string
		}{{0, [2]int64{0, 1}, "b"}, {3, [2]int64{1, 0}, "a"}, {1, [2]int64{4, 1}, "b"}} {
			s := spec
			s.Epochs, s.WeightBy = c.streamEpochs, weightBy
			s.Sources = append([]SourceSpec(nil), spec.Sources...)
			s.Sources[0].Epochs, s.Sources[1].Epochs = c.own[0], c.own[1]
			state := t.TempDir()
			full := collectKeeping(t, s, dir, 2, nil, state)
			seen := map[string]int{}
			for _, rank := range full {
				for _, it := range rank {
					seen[itemText(it)]++
				}
			}
			once := 0
			for rec, n := range seen {
				if strings.HasPrefix(rec, c.once) {
					once++
					if n != 1 {
						t.Fatalf("weight_by %q, %+v: %s given %d times, its source has one epoch", weightBy, c, rec, n)
					}
				}
			}
			if want := map[string]int{"a": 38, "b": 8}[c.once]; once != want {
				t.Fatalf("weight_by %q, %+v: %d records of %s, want all %d once", weightBy, c, once, c.once, want)
			}
			positions := []Position{{Rank: 0, Record: 4}, {Rank: 1, Record: 2}}
			got := collectKeeping(t, s, dir, 2, positions, state)
			for r := range got {
				if !reflect.DeepEqual(got[r], full[r][positions[r].Record:]) {
					t.Fatalf("weight_by %q, %+v: rank %d from record %d: %v\nfrom the start: %v", weightBy, c, r, positions[r].Record, got[r], full[r][positions[r].Record:])
				}
			}
		}
	}
	bad := spec
	bad.Sources = append([]SourceSpec(nil), spec.Sources...)
	bad.Sources[1].Epochs = -1
	if err := bad.check(); err == nil {
		t.Fatal("a source of -1 epochs was taken")
	}
}
