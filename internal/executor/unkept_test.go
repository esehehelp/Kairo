package executor

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"kairo/internal/processidentity"
	"kairo/internal/store"
)

type fakeAbsences struct {
	Coordinator
	mu     sync.Mutex
	absent []store.AbsentAttempt
	fail   int
}

func (f *fakeAbsences) ReportAttemptsAbsent(_ context.Context, _ string, absent []store.AbsentAttempt) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail > 0 {
		f.fail--
		return errors.New("daemon down")
	}
	f.absent = append(f.absent, absent...)
	return nil
}

func (f *fakeAbsences) told() []store.AbsentAttempt {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]store.AbsentAttempt(nil), f.absent...)
}

func startRecordedShim(t *testing.T, dir, attemptID string) (AttemptRecord, chan struct{}) {
	t.Helper()
	cmd := exec.Command(os.Args[0], helperExitWhen, filepath.Join(dir, "never"))
	cmd.Env = append(os.Environ(), "KAIRO_ATTEMPT_ID="+attemptID)
	prepareProcessTree(cmd)
	hideTestConsole(cmd)
	job := ""
	if runtime.GOOS == "windows" {
		job = "kairo-test-" + attemptID + "-" + strconv.Itoa(os.Getpid())
	}
	if err := os.MkdirAll(recordsDir(dir), 0o755); err != nil {
		t.Fatal(err)
	}
	shim, goAhead, err := shimCommand(cmd, exitPath(dir, attemptID))
	if err != nil {
		t.Fatal(err)
	}
	readEnd := shim.Stdin.(*os.File)
	if err = shim.Start(); err != nil {
		t.Fatal(err)
	}
	readEnd.Close()
	exited := make(chan struct{})
	go func() { _ = shim.Wait(); close(exited) }()
	t.Cleanup(func() { _ = shim.Process.Kill(); <-exited })
	tree, err := attachTree(shim, job)
	if err != nil {
		t.Fatal(err)
	}
	identity, err := processidentity.ForPID(shim.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	record := AttemptRecord{AttemptID: attemptID, ExecutorID: "e", LeaseID: "lease", Epoch: 3, PID: shim.Process.Pid, Identity: identity, Job: job}
	if err = writeRecord(dir, record); err != nil {
		t.Fatal(err)
	}
	if err = sendGoAhead(goAhead); err != nil {
		t.Fatal(err)
	}
	tree.close()
	return record, exited
}

func TestALostAttemptStillRunningIsStoppedAndToldAbsentOnceTheDaemonAnswers(t *testing.T) {
	dir := t.TempDir()
	record, exited := startRecordedShim(t, dir, "att_lost")
	defer func(poll, retry time.Duration) { adoptPoll, unkeptStopRetry = poll, retry }(adoptPoll, unkeptStopRetry)
	adoptPoll, unkeptStopRetry = 50*time.Millisecond, 0
	fake := &fakeAbsences{fail: 1}
	e := NewLocal("e", fake, dir, slog.Default())
	e.StopLost([]AttemptRecord{record, {AttemptID: "att_told", ExecutorID: "e"}, {AttemptID: "att_other", ExecutorID: "x"}}, []store.AbsentAttempt{{AttemptID: "att_told", ExecutorID: "e"}})
	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		t.Fatal("a lost attempt still running was not stopped")
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		e.mu.Lock()
		s := e.stopping["att_lost"]
		waiting := s != nil && !s.running
		e.mu.Unlock()
		if waiting || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(fake.told()) != 0 {
		t.Fatalf("told while the daemon failed: %+v", fake.told())
	}
	if _, err := os.Stat(recordPath(dir, "att_lost")); err != nil {
		t.Fatalf("the record went before its absence was told: %v", err)
	}
	e.retryStops()
	for len(fake.told()) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if told := fake.told(); len(told) != 1 || told[0].AttemptID != "att_lost" {
		t.Fatalf("absence told once the daemon answered: %+v (a lost attempt told absent already, or of another executor, is not stopped)", told)
	}
	if err := recordGone(recordPath(dir, "att_lost")); err != nil {
		t.Fatalf("the record was kept once its absence was told: %v", err)
	}
}

func TestAnAttemptTheDaemonDoesNotAdoptIsStoppedAndToldAbsent(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], helperExitWhen, filepath.Join(dir, "never"))
	cmd.Env = append(os.Environ(), "KAIRO_ATTEMPT_ID=att_unkept")
	prepareProcessTree(cmd)
	hideTestConsole(cmd)
	job := ""
	if runtime.GOOS == "windows" {
		job = "kairo-test-unkept-" + strconv.Itoa(os.Getpid())
	}
	if err := os.MkdirAll(recordsDir(dir), 0o755); err != nil {
		t.Fatal(err)
	}
	shim, goAhead, err := shimCommand(cmd, exitPath(dir, "att_unkept"))
	if err != nil {
		t.Fatal(err)
	}
	readEnd := shim.Stdin.(*os.File)
	if err = shim.Start(); err != nil {
		t.Fatal(err)
	}
	readEnd.Close()
	exited := make(chan struct{})
	go func() { _ = shim.Wait(); close(exited) }()
	t.Cleanup(func() { _ = shim.Process.Kill(); <-exited })
	tree, err := attachTree(shim, job)
	if err != nil {
		t.Fatal(err)
	}
	identity, err := processidentity.ForPID(shim.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	record := AttemptRecord{AttemptID: "att_unkept", ExecutorID: "e", LeaseID: "lease", Epoch: 3, PID: shim.Process.Pid, Identity: identity, Job: job}
	if err = writeRecord(dir, record); err != nil {
		t.Fatal(err)
	}
	if err = sendGoAhead(goAhead); err != nil {
		t.Fatal(err)
	}
	tree.close()
	defer func(was time.Duration) { adoptPoll = was }(adoptPoll)
	adoptPoll = 50 * time.Millisecond
	fake := &fakeAbsences{}
	e := NewLocal("e", fake, dir, slog.Default())
	e.Adopt([]AttemptRecord{record}, nil)
	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		t.Fatal("an attempt the daemon did not adopt still runs")
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(fake.told()) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if told := fake.told(); len(told) != 1 || told[0].AttemptID != "att_unkept" || told[0].ExecutorID != "e" {
		t.Fatalf("absence told: %+v", told)
	}
	if err = recordGone(recordPath(dir, "att_unkept")); err != nil {
		t.Fatalf("the record of an attempt stopped as not adopted was kept: %v", err)
	}
}
