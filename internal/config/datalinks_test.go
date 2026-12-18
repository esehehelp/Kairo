package config

import (
	"strings"
	"testing"

	"kairo/internal/datalink"
)

func TestAgentDataLinksNameAPeerAndAnInterface(t *testing.T) {
	agentBase := "server_url = \"https://192.0.2.12:7474\"\ntoken = \"kairo_node_x\"\n[node]\nid = \"host-a\"\nname = \"host-a\"\n[[executors]]\nid = \"host-a-linux\"\nkind = \"" + testKind + "\"\n"
	link := "[[data_links]]\npeer = \"host-b\"\ninterface = \"thunderbolt0\"\n"
	packs := "[packs]\nlisten = \"LISTEN\"\naddr = \"192.0.2.14:7475\"\ncert_file = \"pack.pem\"\nkey_file = \"pack-key.pem\"\n"
	a, err := LoadAgent(writeConfig(t, agentBase+link))
	if !datalink.Supported {
		if err == nil || !strings.Contains(err.Error(), "Linux") {
			t.Fatalf("links where they are not set up: %v", err)
		}
		return
	}
	if err != nil || len(a.Links()) != 1 || a.Links()[0] != (datalink.Link{Peer: "host-b", Interface: "thunderbolt0"}) {
		t.Fatalf("a link: %+v %v", a.DataLinks, err)
	}
	for name, body := range map[string]string{
		"itself":       "[[data_links]]\npeer = \"host-a\"\ninterface = \"thunderbolt0\"\n",
		"no interface": "[[data_links]]\npeer = \"host-b\"\n",
		"twice":        link + link,
	} {
		if _, err := LoadAgent(writeConfig(t, agentBase+body)); err == nil || !strings.Contains(err.Error(), "data_links") {
			t.Errorf("%s: %v", name, err)
		}
	}
	for listen, ok := range map[string]bool{":7475": true, "[::]:7475": true, "0.0.0.0:7475": false, "192.0.2.14:7475": false} {
		_, err := LoadAgent(writeConfig(t, agentBase+link+strings.Replace(packs, "LISTEN", listen, 1)))
		if ok && err != nil || !ok && (err == nil || !strings.Contains(err.Error(), "packs.listen")) {
			t.Errorf("packs.listen %s beside a link: %v", listen, err)
		}
	}
}
