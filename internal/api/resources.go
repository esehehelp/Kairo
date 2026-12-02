package api

import (
	"fmt"
	"net/http"
	"strconv"

	"kairo/internal/machine"
	"kairo/internal/store"
)

// ResourceStatusEntry is a resource of GET /api/resources: its state, plus
// its latest observation, reservations and holders.
type ResourceStatusEntry struct {
	store.ResourceInstance
	store.ResourceUsage
}

func (s *Server) resourceStatus(w http.ResponseWriter, r *http.Request) {
	resources, err := s.Store.ListResourceStatus(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	usage, err := s.Store.ListResourceUsage(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	retired := r.URL.Query().Get("retired") == "1"
	entries := make([]ResourceStatusEntry, 0, len(resources))
	for _, resource := range resources {
		if resource.AdminState == "retired" && !retired {
			continue
		}
		entries = append(entries, ResourceStatusEntry{resource, usage[resource.ID]})
	}
	claims, err := s.Store.ListClaims(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	if claims == nil {
		claims = []store.ExternalClaim{}
	}
	machines, err := s.Store.ListMachines(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"resources": entries, "external_claims": claims, "undeclared_gpus": machines.Undeclared})
}

// storeStatus is every store with its latest observation and kept scratch
// (kairo store status).
func (s *Server) storeStatus(w http.ResponseWriter, r *http.Request) {
	stores, err := s.Store.ListStoreStatus(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"stores": stores})
}

func (s *Server) getMachines(w http.ResponseWriter, r *http.Request) {
	machines, err := s.Store.ListMachines(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, machines)
}

// applyMachines replaces the machine declaration (kairo machine apply).
func (s *Server) applyMachines(w http.ResponseWriter, r *http.Request) {
	var body struct {
		machine.Spec
		DryRun bool `json:"dry_run"`
	}
	if err := decode(r, &body); err != nil {
		writeError(w, err)
		return
	}
	result, err := s.Store.ApplyMachines(r.Context(), body.Spec, body.DryRun)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) enableResource(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.SetResourceAdminState(r.Context(), r.PathValue("id"), "enabled", ""); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]bool{"ok": true})
}

func (s *Server) quarantineResource(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Reason string `json:"reason"`
	}
	if err := decodeOptional(r, &body); err != nil {
		writeError(w, err)
		return
	}
	if err := s.Store.SetResourceAdminState(r.Context(), r.PathValue("id"), "quarantined", body.Reason); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]bool{"ok": true})
}

func (s *Server) reconcileResource(w http.ResponseWriter, r *http.Request) {
	if s.ObserveOnly {
		writeError(w, errObserveOnly)
		return
	}
	var body struct {
		ConfirmProcessAbsent bool `json:"confirm_process_absent"`
	}
	if err := decodeOptional(r, &body); err != nil {
		writeError(w, err)
		return
	}
	if err := s.Store.ReconcileResource(r.Context(), r.PathValue("id"), body.ConfirmProcessAbsent); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]bool{"ok": true})
}

// fabricStatus is GET /api/fabric: the fabric's prefix and its nodes.
func (s *Server) fabricStatus(w http.ResponseWriter, r *http.Request) {
	nodes, err := s.Store.FabricNodes(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	links, err := s.Store.FabricLinks(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	segments, err := s.Store.FabricSegments(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"prefix": s.FabricPrefix, "nodes": nodes, "links": links, "segments": segments})
}

// createFabricSegment is POST /api/fabric/segments {"nodes", "mtu"}: a
// segment made by hand (gangs get their own).
func (s *Server) createFabricSegment(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Nodes []string `json:"nodes"`
		MTU   int      `json:"mtu"`
	}
	if s.ObserveOnly {
		writeError(w, errObserveOnly)
		return
	}
	if err := decode(r, &body); err != nil {
		writeError(w, err)
		return
	}
	if s.FabricSegmentPrefix == "" {
		writeError(w, fmt.Errorf("%w: the daemon has no [fabric] segment_prefix", store.ErrFabric))
		return
	}
	seg, err := s.Store.CreateFabricSegment(r.Context(), s.FabricSegmentPrefix, body.Nodes, body.MTU)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, seg)
}

// deleteFabricSegment is DELETE /api/fabric/segments/{vni}.
func (s *Server) deleteFabricSegment(w http.ResponseWriter, r *http.Request) {
	if s.ObserveOnly {
		writeError(w, errObserveOnly)
		return
	}
	vni, err := strconv.Atoi(r.PathValue("vni"))
	if err != nil {
		writeError(w, fmt.Errorf("%w: segment %q", store.ErrNotFound, r.PathValue("vni")))
		return
	}
	if err := s.Store.DeleteFabricSegment(r.Context(), vni); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}
