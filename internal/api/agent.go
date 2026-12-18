package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"kairo/internal/agentops"
	"kairo/internal/store"
)

type AgentLogAppend struct {
	Name   string `json:"name"`
	Offset int64  `json:"offset"`
	Data   []byte `json:"data"`
}

var attemptLogName = regexp.MustCompile(`^([A-Za-z0-9_-]+)\.(stdout|stderr)\.log$`)

var buildName = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._+-]{0,63}$`)

type agentOp struct {
	name    string
	handler http.HandlerFunc
}

func handle[Req, Resp any](s *Server, op agentops.Op[Req, Resp], owner func(context.Context, Req) (string, error), run func(context.Context, Req) (Resp, error)) agentOp {
	return agentOp{name: op.Name, handler: func(w http.ResponseWriter, r *http.Request) {
		var body Req
		limit := op.MaxBody
		if limit == 0 {
			limit = 1 << 20
		}
		if err := decodeUpTo(r, &body, limit); err != nil {
			writeError(w, err)
			return
		}
		node, err := owner(r.Context(), body)
		if err != nil {
			writeError(w, err)
			return
		}
		if node != principalOf(r).NodeID {
			writeError(w, fmt.Errorf("%w: belongs to node %s", ErrForbidden, node))
			return
		}
		if s.ObserveOnly && op.Observe == agentops.Empty {
			writeJSON(w, http.StatusOK, op.Empty)
			return
		}
		if s.ObserveOnly && op.Observe == agentops.Refused {
			writeError(w, errObserveOnly)
			return
		}
		value, err := run(r.Context(), body)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, value)
	}}
}

var okBody = map[string]bool{"ok": true}

func recorded(err error) (agentops.OK, error) { return agentops.OK{OK: true}, err }

func (s *Server) agentOps() []agentOp {
	byExecutor := func(ctx context.Context, b agentops.ExecutorRequest) (string, error) {
		return s.Store.ExecutorNode(ctx, b.ExecutorID)
	}
	byNode := func(_ context.Context, b agentops.NodeRequest) (string, error) { return b.NodeID, nil }
	byLease := func(ctx context.Context, b agentops.LeaseRequest) (string, error) {
		return s.Store.LeaseNode(ctx, b.LeaseID)
	}
	byInput := func(ctx context.Context, b agentops.InputPathRequest) (string, error) {
		return s.Store.ExecutorNode(ctx, b.ExecutorID)
	}
	byObjectStore := func(ctx context.Context, b agentops.ObjectStoreRequest) (string, error) {
		return s.Store.ExecutorNode(ctx, b.ExecutorID)
	}
	return []agentOp{
		handle(s, agentops.Register,
			func(_ context.Context, b agentops.RegisterRequest) (string, error) { return b.Node.ID, nil },
			s.agentRegister),
		handle(s, agentops.Observations,
			func(ctx context.Context, b agentops.ObservationRequest) (string, error) {
				return s.Store.ProviderNode(ctx, b.ProviderID)
			},
			func(ctx context.Context, b agentops.ObservationRequest) (agentops.OK, error) {
				b = s.clocks.atDaemonTime(b, receivedAt(ctx))
				return recorded(s.Store.ApplyObservationBatch(ctx, b.ProviderID, b.Resources, b.Observations, b.Claims))
			}),
		handle(s, agentops.ReserveNext, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.ReservationAnswer, error) {
				reservation, err := s.Store.ReserveNext(ctx, b.ExecutorID)
				return agentops.ReservationAnswer{Reservation: reservation}, err
			}),
		handle(s, agentops.EnsurePreemption, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.CommandsAnswer, error) {
				if s.CentralRoom {
					return agentops.CommandsAnswer{}, nil
				}
				commands, err := s.Store.EnsureRoom(ctx, b.ExecutorID)
				return agentops.CommandsAnswer{Commands: commands}, err
			}),
		handle(s, agentops.Declare,
			func(_ context.Context, b agentops.DeclareRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.DeclareRequest) (store.DeclareResult, error) {
				switch {
				case b.Absent && !b.DryRun:
					return s.Store.WithdrawNode(ctx, b.NodeID)
				case b.Absent:
					return store.DeclareResult{}, errors.New("a dry run needs a declaration")
				case b.Declaration != nil && b.Declaration.GPUs == nil:
					return store.DeclareResult{}, errors.New("declaration.gpus is missing: a declaration names its GPUs, an empty list for none")
				}
				return s.Store.DeclareNode(ctx, b.NodeID, b.Declaration, b.Hash, b.ReadError, b.DryRun)
			}),
		handle(s, agentops.Stores, byNode,
			func(ctx context.Context, b agentops.NodeRequest) (agentops.StoresAnswer, error) {
				stores, err := s.Store.NodeStores(ctx, b.NodeID)
				return agentops.StoresAnswer{Stores: stores}, err
			}),
		handle(s, agentops.StoreObservation,
			func(ctx context.Context, b agentops.StoreObservationRequest) (string, error) {
				return s.Store.StoreNode(ctx, b.Observation.StoreID)
			},
			func(ctx context.Context, b agentops.StoreObservationRequest) (agentops.StoreObservationAnswer, error) {
				remove, err := s.Store.ObserveStore(ctx, b.Observation)
				return agentops.StoreObservationAnswer{OK: true, RemovePacks: remove}, err
			}),
		handle(s, agentops.AttemptScratch,
			func(ctx context.Context, b agentops.AttemptScratchRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.Scratch.AttemptID)
			},
			func(ctx context.Context, b agentops.AttemptScratchRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordAttemptScratch(ctx, b.Scratch))
			}),
		handle(s, agentops.AttemptsAbsent,
			func(ctx context.Context, b agentops.AttemptsAbsentRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.AttemptsAbsentRequest) (agentops.OK, error) {
				return recorded(s.Store.ReportAttemptsAbsent(ctx, b.ExecutorID, b.Absent))
			}),
		handle(s, agentops.ScratchToSettle, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.ScratchAnswer, error) {
				scratch, err := s.Store.ScratchToSettle(ctx, b.ExecutorID)
				return agentops.ScratchAnswer{Scratch: scratch}, err
			}),
		handle(s, agentops.SettleScratch,
			func(ctx context.Context, b agentops.SettleScratchRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.Settled.AttemptID)
			},
			func(ctx context.Context, b agentops.SettleScratchRequest) (agentops.OK, error) {
				return recorded(s.Store.SettleScratch(ctx, b.Settled))
			}),
		handle(s, agentops.RunOutput,
			func(ctx context.Context, b agentops.RunOutputRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.Output.AttemptID)
			},
			func(ctx context.Context, b agentops.RunOutputRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordRunOutput(ctx, b.Output))
			}),
		handle(s, agentops.PacksToMake, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.PacksAnswer, error) {
				packs, err := s.Store.PacksToMake(ctx, b.ExecutorID)
				return agentops.PacksAnswer{Packs: packs}, err
			}),
		handle(s, agentops.RecordPack,
			func(ctx context.Context, b agentops.RecordPackRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.Made.ExecutorID)
			},
			func(ctx context.Context, b agentops.RecordPackRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordPack(ctx, b.Made))
			}),
		handle(s, agentops.CopiesToMake, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.CopiesAnswer, error) {
				copies, err := s.Store.CopiesToMake(ctx, b.ExecutorID)
				return agentops.CopiesAnswer{Copies: copies}, err
			}),
		handle(s, agentops.RecordDescribed, byObjectStore,
			func(ctx context.Context, b agentops.ObjectStoreRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordDescribed(ctx, b.ExecutorID, b.ObjectID, b.StoreID))
			}),
		handle(s, agentops.AbandonCopy,
			func(ctx context.Context, b agentops.AbandonCopyRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.AbandonCopyRequest) (agentops.OK, error) {
				return recorded(s.Store.AbandonCopy(ctx, b.ExecutorID, b.ObjectID, b.StoreID, b.Reserved))
			}),
		handle(s, agentops.AbandonPack,
			func(ctx context.Context, b agentops.AbandonPackRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.AbandonPackRequest) (agentops.OK, error) {
				return recorded(s.Store.AbandonPack(ctx, b.ExecutorID, b.ObjectID, b.Reason))
			}),
		handle(s, agentops.PackProblem,
			func(ctx context.Context, b agentops.PackProblemRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.PackProblemRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordPackProblem(ctx, b.ExecutorID, b.ObjectID, b.Problem))
			}),
		handle(s, agentops.EngineHealth,
			func(ctx context.Context, b agentops.EngineHealthRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.EngineHealthRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordEngineHealth(ctx, b.ExecutorID, b.Problem))
			}),
		handle(s, agentops.InPlaceSources, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.InPlaceSourcesAnswer, error) {
				sources, err := s.Store.InPlaceSources(ctx, b.ExecutorID)
				if sources == nil {
					sources = []store.InPlaceSource{}
				}
				return agentops.InPlaceSourcesAnswer{Sources: sources}, err
			}),
		handle(s, agentops.InputGone, byInput,
			func(ctx context.Context, b agentops.InputPathRequest) (agentops.OK, error) {
				return recorded(s.Store.InputGone(ctx, b.ExecutorID, b.ObjectID, b.Path))
			}),
		handle(s, agentops.InputIsFile, byInput,
			func(ctx context.Context, b agentops.InputPathRequest) (agentops.OK, error) {
				return recorded(s.Store.InputIsFile(ctx, b.ExecutorID, b.ObjectID, b.Path))
			}),
		handle(s, agentops.ClaimShed, byObjectStore,
			func(ctx context.Context, b agentops.ObjectStoreRequest) (agentops.OK, error) {
				return recorded(s.Store.ClaimShed(ctx, b.ExecutorID, b.ObjectID, b.StoreID))
			}),
		handle(s, agentops.RawPlaced,
			func(ctx context.Context, b agentops.RawPlacedRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.RawPlacedRequest) (agentops.OK, error) {
				return recorded(s.Store.RawPlaced(ctx, b.ExecutorID, b.StoreID, b.Root, b.File))
			}),
		handle(s, agentops.RawIdentity,
			func(ctx context.Context, b agentops.RawIdentityRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.RawIdentityRequest) (agentops.RawIdentityAnswer, error) {
				f, found, err := s.Store.RawIdentity(ctx, b.ExecutorID, b.URL)
				return agentops.RawIdentityAnswer{File: f, Found: found}, err
			}),
		handle(s, agentops.RawSources,
			func(ctx context.Context, b agentops.RawIdentityRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.RawIdentityRequest) (agentops.RawSourcesAnswer, error) {
				sources, err := s.Store.RawSources(ctx, b.ExecutorID, b.URL)
				return agentops.RawSourcesAnswer{Sources: sources}, err
			}),
		handle(s, agentops.RawRead,
			func(_ context.Context, b agentops.RawReadRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.RawReadRequest) (agentops.PackReadAnswer, error) {
				read, err := s.Store.AuthorizeRawRead(ctx, b.NodeID, b.SHA256, b.Token)
				return agentops.PackReadAnswer{Read: read}, err
			}),
		handle(s, agentops.ObjectSources,
			func(ctx context.Context, b agentops.RawIdentityRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.RawIdentityRequest) (agentops.ObjectSourcesAnswer, error) {
				sources, err := s.Store.ObjectFileSources(ctx, b.ExecutorID, b.URL)
				return agentops.ObjectSourcesAnswer{Sources: sources}, err
			}),
		handle(s, agentops.ObjectRead,
			func(_ context.Context, b agentops.ObjectReadRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.ObjectReadRequest) (agentops.ObjectReadAnswer, error) {
				read, err := s.Store.AuthorizeObjectRead(ctx, b.NodeID, b.ObjectID, b.Path, b.Token)
				return agentops.ObjectReadAnswer{Read: read}, err
			}),
		handle(s, agentops.DatabaseChecked,
			func(_ context.Context, b agentops.DatabaseCheckRequest) (string, error) { return b.Check.NodeID, nil },
			func(ctx context.Context, b agentops.DatabaseCheckRequest) (agentops.DatabaseCheckAnswer, error) {
				result, err := s.Store.RecordDatabaseCheck(ctx, b.Check)
				return agentops.DatabaseCheckAnswer{Result: result}, err
			}),
		handle(s, agentops.RawRecords,
			func(ctx context.Context, b agentops.RawRecordsRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.RawRecordsRequest) (agentops.OK, error) {
				return recorded(s.Store.RawRecords(ctx, b.ExecutorID, b.Count))
			}),
		handle(s, agentops.KeepIdentity,
			func(ctx context.Context, b agentops.KeepIdentityRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.KeepIdentityRequest) (agentops.OK, error) {
				return recorded(s.Store.KeepIdentity(ctx, b.ExecutorID, b.ObjectID, b.StoreID, b.List))
			}),
		handle(s, agentops.RecordSupersession,
			func(ctx context.Context, b agentops.SupersessionRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.SupersessionRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordSupersession(ctx, b.ExecutorID, b.ObjectID, b.StoreID, b.Later, b.Dropped, b.Covered))
			}),
		handle(s, agentops.RemovalsToMake, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.RemovalsAnswer, error) {
				removals, err := s.Store.CheckpointRemovalsToMake(ctx, b.ExecutorID)
				return agentops.RemovalsAnswer{Removals: removals}, err
			}),
		handle(s, agentops.SettleRemoval,
			func(ctx context.Context, b agentops.SettleRemovalRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.Settled.ExecutorID)
			},
			func(ctx context.Context, b agentops.SettleRemovalRequest) (agentops.OK, error) {
				return recorded(s.Store.SettleCheckpointRemoval(ctx, b.Settled))
			}),
		handle(s, agentops.InventoryDurable,
			func(ctx context.Context, b agentops.InventoryRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.Listing.ExecutorID)
			},
			func(ctx context.Context, b agentops.InventoryRequest) (store.DurableInventory, error) {
				return s.Store.InventoryDurable(ctx, b.Listing)
			}),
		handle(s, agentops.AdoptCopies,
			func(ctx context.Context, b agentops.AdoptCopiesRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.AdoptCopiesRequest) (agentops.AdoptedAnswer, error) {
				n, err := s.Store.AdoptCopies(ctx, b.ExecutorID, b.StoreID, b.Root, b.Copies)
				return agentops.AdoptedAnswer{Adopted: n}, err
			}),
		handle(s, agentops.RecordCopy,
			func(ctx context.Context, b agentops.RecordCopyRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.Made.ExecutorID)
			},
			func(ctx context.Context, b agentops.RecordCopyRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordCopy(ctx, b.Made))
			}),
		handle(s, agentops.FetchesToMake, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.FetchesAnswer, error) {
				fetches, err := s.Store.FetchesToMake(ctx, b.ExecutorID)
				return agentops.FetchesAnswer{Fetches: fetches}, err
			}),
		handle(s, agentops.RecordFetch,
			func(ctx context.Context, b agentops.RecordFetchRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.Made.ExecutorID)
			},
			func(ctx context.Context, b agentops.RecordFetchRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordFetch(ctx, b.Made))
			}),
		handle(s, agentops.RefuseFetch,
			func(ctx context.Context, b agentops.RefuseFetchRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.Refused.ExecutorID)
			},
			func(ctx context.Context, b agentops.RefuseFetchRequest) (agentops.OK, error) {
				return recorded(s.Store.RefuseFetch(ctx, b.Refused))
			}),
		handle(s, agentops.DeletionsToMake, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.DeletionsAnswer, error) {
				deletions, err := s.Store.DeletionsToMake(ctx, b.ExecutorID)
				return agentops.DeletionsAnswer{Deletions: deletions}, err
			}),
		handle(s, agentops.SettleDeletion,
			func(ctx context.Context, b agentops.SettleDeletionRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.Settled.ExecutorID)
			},
			func(ctx context.Context, b agentops.SettleDeletionRequest) (agentops.OK, error) {
				return recorded(s.Store.SettleDeletion(ctx, b.Settled))
			}),
		handle(s, agentops.SourcesInUse, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.SourceIDsAnswer, error) {
				ids, err := s.Store.SourcesInUse(ctx, b.ExecutorID)
				return agentops.SourceIDsAnswer{Sources: ids}, err
			}),
		handle(s, agentops.EvictionsToMake,
			func(ctx context.Context, b agentops.EvictionsRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.EvictionsRequest) (agentops.EvictionsAnswer, error) {
				evictions, err := s.Store.EvictionsToMake(ctx, b.ExecutorID, b.RawWanted)
				return agentops.EvictionsAnswer{Evictions: evictions}, err
			}),
		handle(s, agentops.SettleEviction,
			func(ctx context.Context, b agentops.SettleEvictionRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.Settled.ExecutorID)
			},
			func(ctx context.Context, b agentops.SettleEvictionRequest) (agentops.OK, error) {
				return recorded(s.Store.SettleEviction(ctx, b.Settled))
			}),
		handle(s, agentops.ScrubsToMake, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.ScrubsAnswer, error) {
				scrubs, err := s.Store.ScrubsToMake(ctx, b.ExecutorID)
				return agentops.ScrubsAnswer{Scrubs: scrubs}, err
			}),
		handle(s, agentops.RecordScrub,
			func(ctx context.Context, b agentops.RecordScrubRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.Result.ExecutorID)
			},
			func(ctx context.Context, b agentops.RecordScrubRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordScrub(ctx, b.Result))
			}),
		handle(s, agentops.PackRead,
			func(_ context.Context, b agentops.PackReadRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.PackReadRequest) (agentops.PackReadAnswer, error) {
				read, err := s.Store.AuthorizePackRead(ctx, b.NodeID, b.ObjectID, b.Token)
				return agentops.PackReadAnswer{Read: read}, err
			}),
		handle(s, agentops.ServiceAuthorize,
			func(_ context.Context, b agentops.ServiceAuthorizeRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.ServiceAuthorizeRequest) (agentops.ServiceAuthorizeAnswer, error) {
				target, err := s.Store.AuthorizeService(ctx, b.NodeID, b.AttemptID, b.HostPort, b.Token)
				return agentops.ServiceAuthorizeAnswer{Target: target}, err
			}),
		handle(s, agentops.NetBenches,
			func(_ context.Context, b agentops.NetBenchesRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.NetBenchesRequest) (agentops.NetBenchesAnswer, error) {
				benches, err := s.Store.NetBenches(ctx, b.NodeID)
				return agentops.NetBenchesAnswer{Benches: benches}, err
			}),
		handle(s, agentops.NetBenchStatus,
			func(_ context.Context, b agentops.NetBenchRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.NetBenchRequest) (agentops.NetBenchStatusAnswer, error) {
				status, err := s.Store.NetBenchStatus(ctx, b.NodeID, b.RunID)
				return agentops.NetBenchStatusAnswer{Status: status}, err
			}),
		handle(s, agentops.NetBenchStart,
			func(_ context.Context, b agentops.NetBenchStartRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.NetBenchStartRequest) (agentops.OK, error) {
				return recorded(s.Store.NetBenchStart(ctx, b.NodeID, b.RunID, b.Start))
			}),
		handle(s, agentops.NetBenchPoints,
			func(_ context.Context, b agentops.NetBenchPointsRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.NetBenchPointsRequest) (agentops.OK, error) {
				return recorded(s.Store.NetBenchPoints(ctx, b.NodeID, b.RunID, b.Points))
			}),
		handle(s, agentops.NetBenchKind,
			func(_ context.Context, b agentops.NetBenchKindRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.NetBenchKindRequest) (agentops.OK, error) {
				return recorded(s.Store.NetBenchKind(ctx, b.NodeID, b.RunID, b.Kind, b.Reference))
			}),
		handle(s, agentops.NetBenchFinish,
			func(_ context.Context, b agentops.NetBenchFinishRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.NetBenchFinishRequest) (agentops.OK, error) {
				return recorded(s.Store.NetBenchFinish(ctx, b.NodeID, b.RunID, b.Finish))
			}),
		handle(s, agentops.NetBenchAuthorize,
			func(_ context.Context, b agentops.NetBenchAuthorizeRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.NetBenchAuthorizeRequest) (agentops.OK, error) {
				return recorded(s.Store.AuthorizeBenchNet(ctx, b.NodeID, b.RunID, b.Token))
			}),
		handle(s, agentops.UnlaunchedLeases,
			func(ctx context.Context, b agentops.UnlaunchedRequest) (string, error) {
				return s.Store.ExecutorNode(ctx, b.ExecutorID)
			},
			func(ctx context.Context, b agentops.UnlaunchedRequest) (agentops.LeasesAnswer, error) {
				leases, err := s.Store.ListUnlaunchedLeases(ctx, b.ExecutorID, time.Duration(b.OlderThanSeconds*float64(time.Second)))
				return agentops.LeasesAnswer{Leases: leases}, err
			}),
		handle(s, agentops.ValidateReservation, byLease,
			func(ctx context.Context, b agentops.LeaseRequest) (agentops.OK, error) {
				return recorded(s.Store.ValidateReservation(ctx, b.LeaseID, b.Epoch))
			}),
		handle(s, agentops.MarkLeasePrepared, byLease,
			func(ctx context.Context, b agentops.LeaseRequest) (agentops.OK, error) {
				return recorded(s.Store.MarkLeasePrepared(ctx, b.LeaseID, b.Epoch))
			}),
		handle(s, agentops.ReleaseReservation, byLease,
			func(ctx context.Context, b agentops.LeaseRequest) (agentops.OK, error) {
				return recorded(s.Store.ReleaseReservation(ctx, b.LeaseID, b.Epoch, b.Reason))
			}),
		handle(s, agentops.AuthorizeLaunch,
			func(ctx context.Context, b agentops.AuthorizeRequest) (string, error) {
				return s.Store.LeaseNode(ctx, b.Reservation.Lease.ID)
			},
			func(ctx context.Context, b agentops.AuthorizeRequest) (agentops.LaunchAnswer, error) {
				launch, err := s.Store.AuthorizeLaunch(ctx, &b.Reservation)
				return agentops.LaunchAnswer{Launch: launch}, err
			}),
		handle(s, agentops.ActivateLaunch,
			func(ctx context.Context, b agentops.ActivateRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			func(ctx context.Context, b agentops.ActivateRequest) (agentops.OK, error) {
				return recorded(s.Store.ActivateLaunch(ctx, b.AttemptID, b.LeaseID, b.Epoch, b.Token, b.PID, b.ProcessIdentity))
			}),
		handle(s, agentops.SetLogPaths,
			func(ctx context.Context, b agentops.LogPathsRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			s.agentSetLogPaths),
		handle(s, agentops.LogProblem,
			func(ctx context.Context, b agentops.LogProblemRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			func(ctx context.Context, b agentops.LogProblemRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordAttemptLogProblem(ctx, b.AttemptID, b.Problem))
			}),
		handle(s, agentops.MarkProcessExited,
			func(ctx context.Context, b agentops.ProcessExitedRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			func(ctx context.Context, b agentops.ProcessExitedRequest) (agentops.OK, error) {
				return recorded(s.Store.MarkAttemptProcessExited(ctx, b.AttemptID, b.Role, b.Rank, b.Identity))
			}),
		handle(s, agentops.RecordTerminal,
			func(ctx context.Context, b agentops.TerminalRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			func(ctx context.Context, b agentops.TerminalRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordTerminal(ctx, b.AttemptID, b.LeaseID, b.Epoch, b.ExitCode, b.ExitSignal))
			}),
		handle(s, agentops.QuiescenceCandidates, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.CandidatesAnswer, error) {
				candidates, err := s.Store.ListQuiescenceCandidates(ctx, b.ExecutorID)
				return agentops.CandidatesAnswer{Candidates: candidates}, err
			}),
		handle(s, agentops.FinalizeQuiescence,
			func(ctx context.Context, b agentops.AttemptLeaseRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			func(ctx context.Context, b agentops.AttemptLeaseRequest) (agentops.OK, error) {
				return recorded(s.Store.FinalizeQuiescence(ctx, b.AttemptID, b.LeaseID, b.Epoch))
			}),
		handle(s, agentops.QuarantineTerms, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.TerminationsAnswer, error) {
				terminations, err := s.Store.ListQuarantineTerminations(ctx, b.ExecutorID)
				return agentops.TerminationsAnswer{Terminations: terminations}, err
			}),
		handle(s, agentops.QuarantineTerminated,
			func(ctx context.Context, b agentops.AttemptRequest) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			func(ctx context.Context, b agentops.AttemptRequest) (agentops.OK, error) {
				return recorded(s.Store.MarkQuarantineTerminated(ctx, b.AttemptID))
			}),
		handle(s, agentops.ForceStopOrders, byExecutor,
			func(ctx context.Context, b agentops.ExecutorRequest) (agentops.ForceStopOrdersAnswer, error) {
				orders, err := s.Store.ForceStopOrders(ctx, b.ExecutorID)
				return agentops.ForceStopOrdersAnswer{Orders: orders}, err
			}),
		handle(s, agentops.ForceStopAcked,
			func(ctx context.Context, b agentops.ForceStopAck) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			func(ctx context.Context, b agentops.ForceStopAck) (agentops.OK, error) {
				return recorded(s.Store.AckForceStop(ctx, b.AttemptID, b.Phase, b.Detail))
			}),
		handle(s, agentops.AttemptUsed,
			func(ctx context.Context, b agentops.AttemptUsage) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			func(ctx context.Context, b agentops.AttemptUsage) (agentops.OK, error) {
				return recorded(s.Store.RecordAttemptUsage(ctx, b.AttemptID, b.Usage()))
			}),
		handle(s, agentops.FabricSync,
			func(_ context.Context, b agentops.FabricSyncRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.FabricSyncRequest) (store.FabricView, error) {
				if s.FabricPrefix == "" {
					return store.FabricView{}, fmt.Errorf("%w: the daemon has no [fabric] prefix", store.ErrFabric)
				}
				return s.Store.SyncFabric(ctx, b.NodeID, store.FabricPlan{Prefix: s.FabricPrefix, ASN: s.FabricASN, VXLANPort: s.FabricVXLANPort, SegmentPrefix: s.FabricSegmentPrefix, ServicePolicy: s.FabricServicePolicy, Stun: s.FabricStun, Networks: s.FabricNetworks, DaemonNode: s.FabricDaemonNode, Reflectors: s.FabricReflectors}, b.FabricSelf)
			}),
		handle(s, agentops.FabricLinksSaid,
			func(_ context.Context, b agentops.FabricLinksRequest) (string, error) { return b.NodeID, nil },
			func(ctx context.Context, b agentops.FabricLinksRequest) (agentops.OK, error) {
				return recorded(s.Store.RecordFabricLinks(ctx, b.NodeID, b.FabricLinksReport))
			}),
		handle(s, agentops.AttemptStreamsSaid,
			func(ctx context.Context, b agentops.AttemptStreams) (string, error) {
				return s.Store.AttemptNode(ctx, b.AttemptID)
			},
			func(ctx context.Context, b agentops.AttemptStreams) (agentops.OK, error) {
				return recorded(s.Store.RecordAttemptStreams(ctx, b.AttemptID, b.Streams))
			}),
	}
}

func (s *Server) agentRegister(ctx context.Context, b agentops.RegisterRequest) (agentops.RegisterAnswer, error) {
	var none agentops.RegisterAnswer
	if b.Node.ID == "" || b.Node.Name == "" {
		return none, errors.New("node.id and node.name are required")
	}
	if b.UptimeSeconds != nil {
		nanos := math.Ceil(*b.UptimeSeconds * float64(time.Second))
		if !(nanos > 0 && nanos < float64(math.MaxInt64)) {
			return none, errors.New("uptime_seconds must be positive and fit in a duration")
		}
		bootedAt := time.Now().UTC().Add(-time.Duration(nanos)).Format(time.RFC3339Nano)
		b.Node.BootedAt = &bootedAt
	}
	if b.Build != "" && !buildName.MatchString(b.Build) {
		return none, fmt.Errorf("build %q is not a build name (letters, digits, '.', '_', '+' and '-', at most 64)", b.Build)
	}
	b.Node.Enabled = true
	if err := s.Store.UpsertNode(ctx, b.Node); err != nil {
		return none, err
	}
	for _, p := range b.Providers {
		if p.ID == "" || p.Kind == "" {
			return none, errors.New("provider id and kind are required")
		}
		if err := s.Store.UpsertProvider(ctx, p.ID, b.Node.ID, p.Kind, nil); err != nil {
			return none, err
		}
		s.clocks.forget(p.ID)
	}
	stale := map[string]int{}
	adopted := []string{}
	declared := make([]string, 0, len(b.Executors))
	for _, e := range b.Executors {
		if e.ID == "" {
			return none, errors.New("executor id is required")
		}
		e.NodeID = b.Node.ID
		if err := s.Store.UpsertExecutor(ctx, e); err != nil {
			return none, err
		}
		declared = append(declared, e.ID)
		switch {
		case s.ObserveOnly:
		case e.Enabled:
			n, kept, err := s.Store.ReregisterExecutor(ctx, e.ID, b.Adopt)
			if err != nil {
				return none, err
			}
			stale[e.ID] = n
			adopted = append(adopted, kept...)
			if _, err := s.Store.ConfirmAttemptsAbsent(ctx, e.ID, b.Absent); err != nil {
				return none, err
			}
		default:
			n, _, err := s.Store.ReregisterExecutor(ctx, e.ID, nil)
			if err != nil {
				return none, err
			}
			stale[e.ID] = n
		}
	}
	if s.ObserveOnly {
		for _, a := range b.Adopt {
			adopted = append(adopted, a.AttemptID)
		}
		s.recordBuild(ctx, b.Node.ID, b.Build)
		return agentops.RegisterAnswer{StaleLeases: stale, Adopted: adopted}, nil
	}
	if _, err := s.Store.UndeclareExecutors(ctx, b.Node.ID, declared); err != nil {
		return none, err
	}
	onNode, err := s.Store.NodeExecutorIDs(ctx, b.Node.ID)
	if err != nil {
		return none, err
	}
	lost, err := s.Store.NodeLostAttemptIDs(ctx, b.Node.ID)
	if err != nil {
		return none, err
	}
	s.recordBuild(ctx, b.Node.ID, b.Build)
	return agentops.RegisterAnswer{StaleLeases: stale, Adopted: adopted, NodeExecutors: onNode, NodeAttempts: lost}, nil
}

func (s *Server) recordBuild(ctx context.Context, nodeID, build string) {
	if err := s.Store.RecordNodeBuild(ctx, nodeID, build); err != nil {
		slog.Warn("the build of a node's agent not recorded; its registration stands", "node_id", nodeID, "build", build, "error", err)
	}
}

func (s *Server) agentSetLogPaths(ctx context.Context, b agentops.LogPathsRequest) (agentops.OK, error) {
	paths := make([]string, 0, 2)
	for _, path := range []string{b.StdoutPath, b.StderrPath} {
		name := path[strings.LastIndexAny(path, `/\`)+1:]
		if attempt, _ := logAttempt(name); attempt != b.AttemptID {
			return agentops.OK{}, fmt.Errorf("log %q is not named after attempt %s", name, b.AttemptID)
		}
		local, err := s.agentLogPath(name)
		if err != nil {
			return agentops.OK{}, err
		}
		paths = append(paths, local)
	}
	if !strings.HasSuffix(paths[0], ".stdout.log") || !strings.HasSuffix(paths[1], ".stderr.log") {
		return agentops.OK{}, errors.New("stdout_path and stderr_path must name the .stdout.log and .stderr.log files")
	}
	return recorded(s.Store.SetAttemptLogPaths(ctx, b.AttemptID, b.Epoch, paths[0], paths[1]))
}

func logAttempt(name string) (string, bool) {
	match := attemptLogName.FindStringSubmatch(name)
	if match == nil {
		return "", false
	}
	return match[1], true
}

func (s *Server) agentLogPath(name string) (string, error) {
	if _, valid := logAttempt(name); !valid {
		return "", fmt.Errorf("invalid attempt log name %q", name)
	}
	if s.LogDirectory == "" {
		return "", errors.New("daemon has no log directory")
	}
	return filepath.Join(s.LogDirectory, name), nil
}

func (s *Server) agentLogAppend(w http.ResponseWriter, r *http.Request) {
	var b AgentLogAppend
	dec := json.NewDecoder(io.LimitReader(r.Body, 8<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&b); err != nil {
		writeError(w, err)
		return
	}
	path, err := s.agentLogPath(b.Name)
	if err != nil {
		writeError(w, err)
		return
	}
	attempt, _ := logAttempt(b.Name)
	node, err := s.Store.AttemptNode(r.Context(), attempt)
	if err != nil {
		writeError(w, err)
		return
	}
	if node != principalOf(r).NodeID {
		writeError(w, fmt.Errorf("%w: attempt %s runs on node %s", ErrForbidden, attempt, node))
		return
	}
	s.logMu.Lock()
	defer s.logMu.Unlock()
	if err = os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		writeLogDirError(w, err)
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		writeLogDirError(w, err)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		writeLogDirError(w, err)
		return
	}
	size := info.Size()
	if b.Offset < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "offset must not be negative", "code": "bad_request"})
		return
	}
	if b.Offset > size {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "log gap", "code": "log_gap", "size": size})
		return
	}
	if skip := size - b.Offset; skip < int64(len(b.Data)) {
		if _, err = f.WriteAt(b.Data[skip:], size); err != nil {
			writeLogDirError(w, err)
			return
		}
		size += int64(len(b.Data)) - skip
	}
	writeJSON(w, http.StatusOK, map[string]any{"size": size})
}

func writeLogDirError(w http.ResponseWriter, err error) {
	writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "daemon log directory: " + err.Error(), "code": codeInternal})
}
