package api

import "net/http"

type route struct {
	method  string
	pattern string
	role    string
	handler http.HandlerFunc
}

func (s *Server) routes() []route {
	routes := []route{
		{"GET", "/health", roleNone, s.health},
		{"GET", "/api/whoami", roleAny, s.whoami},

		{"POST", "/api/projects", roleAdmin, s.applyProject},
		{"POST", "/api/sources", roleAdmin, s.uploadSource},
		{"GET", "/api/control/snapshot", roleAdmin, s.fullControlSnapshot},
		{"GET", "/api/audit", roleRead, s.listAudit},
		{"GET", "/api/sources", roleRead, s.listSources},
		{"GET", "/api/sources/{id}", roleRead, s.getSource},
		{"GET", "/api/projects/{project}", roleRead, s.getProject},
		{"GET", "/api/projects/{project}/tasks/{task}", roleRead, s.getTask},
		{"POST", "/api/projects/{project}/merge", roleAdmin, s.mergeProject},
		{"POST", "/api/projects/{project}/remove", roleAdmin, s.removeProject},
		{"GET", "/api/projects/{project}/files", roleRead, s.projectSpecFiles},
		{"GET", "/api/projects/{project}/object-files", roleRead, s.projectObjectFiles},
		{"GET", "/api/alerts", roleRead, s.controlAlerts},
		{"POST", "/api/projects/{project}/files", roleAdmin, s.changeProjectSpecFiles},
		{"POST", "/api/projects/{project}/tasks/{task}/cancel", roleAdmin, s.cancelTask},
		{"POST", "/api/projects/{project}/tasks/{task}/rerun", roleAdmin, s.rerunTask},
		{"POST", "/api/projects/{project}/tasks/{task}/checkpoint", roleAdmin, s.checkpointTask},
		{"GET", "/api/commands/{id}", roleRead, s.getCommand},

		{"POST", "/api/executions", roleAdmin, s.submitExecution},
		{"GET", "/api/executions", roleRead, s.listExecutions},
		{"GET", "/api/executions/{id}", roleRead, s.getExecution},
		{"POST", "/api/executions/{id}/withdraw", roleAdmin, s.withdrawExecution},
		{"GET", "/api/attempts", roleRead, s.listAttempts},
		{"GET", "/api/attempts/{id}/log", roleRead, s.attemptLog},
		{"GET", "/api/attempts/{id}/progress", roleRead, s.attemptProgress},
		{"GET", "/api/events", roleRead, s.listEvents},

		{"GET", "/api/scopes", roleRead, s.listScopes},
		{"GET", "/api/scopes/{id}", roleRead, s.getScope},
		{"POST", "/api/scopes/{id}/pause", roleAdmin, s.pauseScope},
		{"POST", "/api/scopes/{id}/resume", roleAdmin, s.resumeScope},
		{"GET", "/api/pause-operations/{id}", roleRead, s.getPauseOperation},

		{"GET", "/api/nodes/quarantines", roleRead, s.listNodeQuarantines},
		{"POST", "/api/nodes/{id}/quarantine", roleAdmin, s.quarantineNode},
		{"DELETE", "/api/nodes/{id}/quarantine", roleAdmin, s.releaseNodeQuarantine},
		{"POST", "/api/nodes/{id}/owner-use", roleAdmin, s.useNodeAsOwner},
		{"DELETE", "/api/nodes/{id}/owner-use", roleAdmin, s.ownerDone},
		{"POST", "/api/nodes/{id}/fence", roleAdmin, s.fenceNode},
		{"POST", "/api/nodes/{id}/retire", roleAdmin, s.retireNode},

		{"GET", "/api/services", roleRead, s.listServices},
		{"GET", "/api/worker/services", roleWorker, s.listServices},
		{"GET", servicesRoute + "{project}/{name}/{port}/{path...}", roleRead, s.serviceProxy},
		{"POST", servicesRoute + "{project}/{name}/{port}/{path...}", roleRead, s.serviceProxy},
		{"PUT", servicesRoute + "{project}/{name}/{port}/{path...}", roleRead, s.serviceProxy},
		{"PATCH", servicesRoute + "{project}/{name}/{port}/{path...}", roleRead, s.serviceProxy},
		{"DELETE", servicesRoute + "{project}/{name}/{port}/{path...}", roleRead, s.serviceProxy},
		{"GET", "/api/resources", roleRead, s.resourceStatus},
		{"GET", "/api/waits", roleRead, s.waitTimes},
		{"POST", "/api/resources/{id}/enable", roleAdmin, s.enableResource},
		{"POST", "/api/resources/{id}/quarantine", roleAdmin, s.quarantineResource},
		{"POST", "/api/resources/{id}/reconcile", roleAdmin, s.reconcileResource},
		{"GET", "/api/secrets", roleAdmin, s.listSecrets},
		{"POST", "/api/secrets", roleAdmin, s.putSecret},
		{"DELETE", "/api/secrets/{name}", roleAdmin, s.removeSecret},
		{"GET", "/api/machines", roleRead, s.getMachines},
		{"GET", "/api/machines/nodes/{id}/declaration", roleRead, s.getNodeDeclaration},
		{"POST", "/api/machines", roleAdmin, s.applyMachines},
		{"POST", "/api/machines/forgets", roleAdmin, s.forgetMachine},
		{"GET", "/api/stores", roleRead, s.storeStatus},
		{"GET", "/api/fabric", roleRead, s.fabricStatus},
		{"GET", "/api/fabric/service-flows", roleRead, s.listServiceFlows},
		{"POST", "/api/fabric/segments", roleAdmin, s.createFabricSegment},
		{"DELETE", "/api/fabric/segments/{vni}", roleAdmin, s.deleteFabricSegment},
		{"GET", "/api/data/objects", roleRead, s.listDataObjects},
		{"GET", "/api/data/values", roleRead, s.listDataValues},
		{"GET", "/api/data/routes", roleRead, s.listDataRoutes},
		{"GET", "/api/data/objects/{id}/placement", roleRead, s.getDataPlacement},
		{"POST", "/api/data/imports", roleAdmin, s.importData},
		{"POST", "/api/data/objects/{id}/cancel", roleAdmin, s.cancelImport},
		{"POST", "/api/data/drops", roleAdmin, s.dropData},
		{"POST", "/api/data/releases", roleAdmin, s.releaseSources},
		{"POST", "/api/data/forgets", roleAdmin, s.forgetStore},
		{"POST", "/api/data/fetches", roleAdmin, s.fetchData},
		{"GET", "/api/hardware", roleRead, s.listHardware},
		{"GET", "/api/hardware/samples", roleRead, s.hardwareSamples},
		{"GET", "/api/hardware/leases", roleRead, s.hardwareLeases},
		{"POST", "/api/hardware/{host}/{device}/settings", roleAdmin, s.setDeviceSetting},
		{"DELETE", "/api/hardware/{host}/{device}/settings", roleAdmin, s.clearDeviceSetting},
		{"POST", "/api/hardware/{host}/{device}/bench", roleAdmin, s.createBench},
		{"GET", "/api/hardware/{host}/profile", roleRead, s.hardwareProfile},

		{"POST", "/api/worker/heartbeat", roleWorker, s.workerHeartbeat},
		{"POST", "/api/worker/processes", roleWorker, s.workerProcess},
		{"GET", "/api/worker/commands", roleWorker, s.workerPoll},
		{"POST", "/api/worker/commands/{command}/acks", roleWorker, s.workerAck},
		{"POST", "/api/worker/checkpoints", roleWorker, s.workerCheckpoint},
		{"GET", "/api/worker/bench", roleWorker, s.workerBenchStatus},
		{"GET", "/api/worker/control-snapshot", roleWorker, s.workerControlSnapshot},
		{"POST", "/api/worker/bench/settings", roleWorker, s.workerBenchSetting},
		{"GET", "/api/worker/bench/cpu-energy", roleWorker, s.workerBenchCPUEnergy},
		{"POST", "/api/worker/bench/start", roleWorker, s.workerBenchStart},
		{"POST", "/api/worker/bench/points", roleWorker, s.workerBenchPoints},
		{"POST", "/api/worker/bench/kinds", roleWorker, s.workerBenchKind},
		{"POST", "/api/worker/bench/finish", roleWorker, s.workerBenchFinish},

		{"POST", "/api/agent/logs", roleNode, s.agentLogAppend},
		{"GET", "/api/agent/sources/{id}/{file}", roleNode, s.agentSourceFile},
	}
	for _, op := range append(s.agentOps(), s.controllerOps()...) {
		routes = append(routes, route{"POST", "/api/agent/" + op.name, roleNode, op.handler})
	}
	return routes
}
