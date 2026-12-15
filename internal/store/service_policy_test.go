package store

import (
	"reflect"
	"testing"
)

func TestTheServicePolicyLetsAProjectReachItselfAndOthersOnlyThroughAllowedPorts(t *testing.T) {
	members := []policyMember{
		{address: "10.210.0.3", project: "ja2en-conv", task: "teacher", node: "a"},
		{address: "10.210.0.4", project: "ja2en-conv", task: "student", node: "b"},
		{address: "10.210.0.5", project: "kairo-inference", task: "serve-12b", node: "a", ports: []Port{
			{Container: 8080, Allow: []string{"project:ja2en-conv"}},
			{Container: 9090},
		}},
		{address: "10.210.0.6", project: "kairo-inference", task: "router-1", node: "b"},
		{address: "10.210.0.7", project: "neo-ime", task: "train", node: "b"},
		{address: "10.210.0.8", project: "ja2en-conv-eval", task: "eval", node: "b"},
	}
	got := computeServicePolicy(ServicePolicyCount, "a", members, []string{"10.210.0.2", "10.210.0.1"})
	want := &ServicePolicy{
		Mode:  ServicePolicyCount,
		Local: []string{"10.210.0.3", "10.210.0.5"},
		Hosts: []string{"10.210.0.1", "10.210.0.2"},
		Pairs: []PolicyPair{
			{Src: "10.210.0.4", Dst: "10.210.0.3"},
			{Src: "10.210.0.6", Dst: "10.210.0.5"},
		},
		Ports: []PolicyPort{
			{Src: "10.210.0.3", Dst: "10.210.0.5", Port: 8080},
			{Src: "10.210.0.4", Dst: "10.210.0.5", Port: 8080},
			{Src: "10.210.0.8", Dst: "10.210.0.5", Port: 8080},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("policy on node a:\n got %+v\nwant %+v", got, want)
	}
	routed := computeServicePolicy(ServicePolicyCount, "a", []policyMember{
		{address: "10.210.0.5", project: "kairo-inference", task: "serve-12b", node: "a", ports: []Port{{Container: 8080, Allow: []string{"task:other/router-*"}}}},
		{address: "10.210.0.6", project: "other", task: "router-1", node: "b"},
		{address: "10.210.0.9", project: "other", task: "batch-1", node: "b"},
	}, nil)
	if len(routed.Ports) != 1 || routed.Ports[0].Src != "10.210.0.6" {
		t.Fatalf("a task glob lets only the tasks it names reach the port: %+v", routed.Ports)
	}
	client := computeServicePolicy(ServicePolicyCount, "b", []policyMember{
		{address: "10.210.0.5", project: "kairo-inference", task: "serve-12b", node: "a", ports: []Port{{Container: 8080, Allow: []string{"task:other/router-*"}}}},
		{address: "10.210.0.6", project: "other", task: "router-1", node: "b"},
	}, nil)
	if len(client.Ports) != 1 || client.Ports[0] != (PolicyPort{Src: "10.210.0.6", Dst: "10.210.0.5", Port: 8080}) || len(client.Local) != 1 {
		t.Fatalf("the client's node knows the port it may reach elsewhere, for the replies: %+v", client)
	}
}
