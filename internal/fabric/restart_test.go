package fabric

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"kairo/internal/store"
)

type restartLink struct {
	*fakeLink
	again bool
}

func (r *restartLink) restarted(context.Context) bool {
	again := r.again
	r.again = false
	return again
}

func TestAFabricWhoseVMStartedAgainIsSetUpFromTheLastViewBeforeItCanSync(t *testing.T) {
	link := &restartLink{fakeLink: &fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}}
	view := store.FabricView{Address: "10.200.0.5", Prefix: "10.200.0.0/16", Peers: []store.FabricNode{{NodeID: "daemon", Address: "10.200.0.4", PublicKey: "daemonkey", Reflexive: []string{"203.0.113.9:51820"}}}}
	reachable := true
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link,
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) {
			if !reachable {
				return store.FabricView{}, errors.New("the daemon is reached only through the fabric")
			}
			return view, nil
		}}
	ctx := context.Background()
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	link.address, link.endpoints = "", map[string]string{}
	reachable, link.again = false, true
	if err := m.Once(ctx); err == nil {
		t.Fatal("a sync that cannot reach the daemon succeeded")
	}
	if link.address != "10.200.0.5" || link.endpoints["daemonkey"] != "203.0.113.9:51820" {
		t.Fatalf("after the VM started again: address %q, endpoints %v", link.address, link.endpoints)
	}
	link.address = ""
	if err := m.Once(ctx); err == nil || link.address != "10.200.0.5" {
		t.Fatalf("a set-up that failed once is not tried again at the next failed sync: %q %v", link.address, err)
	}
	reachable, link.address = true, ""
	if err := m.Once(ctx); err != nil || link.address != "10.200.0.5" {
		t.Fatalf("the sync once the daemon is reached: %q %v", link.address, err)
	}
}
