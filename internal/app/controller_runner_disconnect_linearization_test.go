package app

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/genm/sparerunner/internal/domain"
	"github.com/genm/sparerunner/internal/github"
	"github.com/genm/sparerunner/internal/reconcile"
	"github.com/genm/sparerunner/internal/runner"
	"github.com/genm/sparerunner/internal/store"
	"github.com/genm/sparerunner/internal/transport"
)

// disconnectLinearizationStore forces a disconnect after CommitMessage has
// read broker readiness but before the real SQLite claim transaction begins.
// WithoutCancel is intentional: cancellation is an additional fast-path guard,
// while this test must prove the durable revision CAS independently.
type disconnectLinearizationStore struct {
	*store.ControllerStore
	beforeCommit func(store.SingleSlotBinding)
	once         sync.Once
}

func (state *disconnectLinearizationStore) CommitGitHubQueueMessage(
	ctx context.Context,
	message store.GitHubQueueMessage,
	binding store.SingleSlotBinding,
) (store.GitHubMessageCommit, error) {
	state.once.Do(func() {
		if state.beforeCommit != nil {
			state.beforeCommit(binding)
		}
	})
	return state.ControllerStore.CommitGitHubQueueMessage(
		context.WithoutCancel(ctx),
		message,
		binding,
	)
}

// claimLinearizationFixture is a ready, store-backed node whose readiness only
// changes when a test changes it. The Agent sends no heartbeats, so the lease is
// far longer than any run: on a slow host the default four seconds could expire
// between the poll's readiness read and the claim transaction.
type claimLinearizationFixture struct {
	controllerStore *store.ControllerStore
	projection      *reconcile.Controller
	broker          *AgentBroker
	epoch           domain.ControllerEpoch
	runtimeBinding  store.GitHubTargetRuntimeBinding
	agentSnapshot   AgentSnapshot
	agentSession    *fakeAgentSession
	serveResult     <-chan error
}

const (
	linearizationNodeID     domain.NodeID          = "00000000000000000000000000000001"
	linearizationTargetID   domain.TargetID        = "target-disconnect-linearization"
	linearizationProfileID  domain.RunnerProfileID = "profile-disconnect-linearization"
	linearizationScaleSetID store.ScaleSetID       = 7
)

func newClaimLinearizationFixture(t *testing.T) claimLinearizationFixture {
	t.Helper()
	ctx := context.Background()
	privateDirectory := filepath.Join(t.TempDir(), "private")
	if err := os.Mkdir(privateDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	controllerStore, err := store.OpenController(
		ctx,
		filepath.Join(privateDirectory, "controller.db"),
		store.Options{},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = controllerStore.Close() })

	epoch, err := controllerStore.AdvanceEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	enrollOfflineCapacityNode(t, controllerStore, linearizationNodeID, epoch, 1)
	restart, err := controllerStore.RestartSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := reconcile.RestoreRestart(restart, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := controllerStore.ConfigureRunnerProfile(
		ctx,
		store.RunnerProfileUpdatePolicy{
			ProfileID:     linearizationProfileID,
			VersionPolicy: domain.RunnerVersionAutoUpdate,
			RunnerVersion: runner.OfficialRunnerVersion,
			Revision:      1,
		},
	); err != nil {
		t.Fatal(err)
	}
	runtimeBinding := store.GitHubTargetRuntimeBinding{
		TargetID:   linearizationTargetID,
		ScaleSetID: linearizationScaleSetID,
		ProfileID:  linearizationProfileID,
	}
	if _, err := controllerStore.ConfigureGitHubTargetRuntimeBinding(
		ctx,
		runtimeBinding,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := controllerStore.RecordGitHubScaleSetSessionSuccess(
		ctx,
		linearizationScaleSetID,
	); err != nil {
		t.Fatal(err)
	}

	consumers := newStoreBackedAgentConsumers(controllerStore, projection)
	snapshotConsumer, err := reconcile.NewSnapshotConsumer(
		controllerStore,
		projection,
	)
	if err != nil {
		t.Fatal(err)
	}
	consumers.Snapshot = snapshotConsumer
	broker := NewAgentBrokerWithOptions(epoch, consumers, AgentBrokerOptions{
		ReadinessLease: time.Hour,
	})
	t.Cleanup(broker.Close)
	agentSnapshot := AgentSnapshot{
		NodeID:             linearizationNodeID,
		OS:                 domain.OSLinux,
		Arch:               domain.ArchAMD64,
		RunnerVersion:      runner.OfficialRunnerVersion,
		NativeRunnerReady:  true,
		MaxControllerEpoch: epoch,
	}
	agentSession, serveResult := startReadyBrokerSessionWithSnapshot(
		t,
		broker,
		agentSnapshot,
	)
	return claimLinearizationFixture{
		controllerStore: controllerStore,
		projection:      projection,
		broker:          broker,
		epoch:           epoch,
		runtimeBinding:  runtimeBinding,
		agentSnapshot:   agentSnapshot,
		agentSession:    agentSession,
		serveResult:     serveResult,
	}
}

func (fixture claimLinearizationFixture) coordinator(
	t *testing.T,
	stateStore controllerRunnerStore,
	githubSession *runnerCoordinatorFakeSession,
) *ControllerRunnerCoordinator {
	t.Helper()
	coordinator, err := NewControllerRunnerCoordinator(
		stateStore,
		githubSession,
		fixture.broker,
		newRunnerCoordinatorFakeLifecycle(),
		ControllerRunnerConfig{
			ScaleSetID:      github.ScaleSetID(linearizationScaleSetID),
			TargetID:        linearizationTargetID,
			Scope:           "owner/repo",
			ScopeKind:       domain.TargetRepository,
			RunnerProfileID: linearizationProfileID,
			VersionPolicy:   domain.RunnerVersionAutoUpdate,
			NodeID:          linearizationNodeID,
			ControllerEpoch: fixture.epoch,
			Reconciler:      fixture.projection,
		},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	return coordinator
}

// assertUnclaimed proves the stale authority created no claim, kept the slot
// free and never acknowledged or acquired the job.
func (fixture claimLinearizationFixture) assertUnclaimed(
	t *testing.T,
	githubSession *runnerCoordinatorFakeSession,
) {
	t.Helper()
	ctx := context.Background()
	if _, found, err := fixture.controllerStore.GitHubClaim(
		ctx,
		linearizationScaleSetID,
		testControllerRunnerMessage().Jobs[0].RunnerRequestID,
	); err != nil || found {
		t.Fatalf("claim after stale authority = found:%t error:%v", found, err)
	}
	capacity, err := fixture.controllerStore.GitHubSingleSlotCapacity(
		ctx,
		store.SingleSlotBinding{
			TargetID: linearizationTargetID,
			NodeID:   linearizationNodeID,
			Slot:     0,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if capacity != 1 || githubSession.deleteCalls != 0 ||
		githubSession.acquireCalls != 0 {
		t.Fatalf(
			"stale authority slot/ack/acquire = %d/%d/%d",
			capacity,
			githubSession.deleteCalls,
			githubSession.acquireCalls,
		)
	}
}

func TestControllerRunnerDisconnectAfterReadinessBeforeClaimTransactionRejectsStaleAuthority(
	t *testing.T,
) {
	ctx := context.Background()
	fixture := newClaimLinearizationFixture(t)
	controllerStore, runtimeBinding := fixture.controllerStore, fixture.runtimeBinding
	agentSession, serveResult := fixture.agentSession, fixture.serveResult
	beforeDisconnect, err := controllerStore.ReadGitHubPollState(
		ctx,
		runtimeBinding,
		linearizationNodeID,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !beforeDisconnect.ClaimAuthority.Agent.NativeRunnerReady {
		t.Fatalf("precondition Agent authority = %#v", beforeDisconnect.ClaimAuthority.Agent)
	}

	stateStore := &disconnectLinearizationStore{
		ControllerStore: controllerStore,
	}
	var authorityAtCommit store.GitHubAgentPollAuthority
	var afterDisconnect store.GitHubPollState
	stateStore.beforeCommit = func(binding store.SingleSlotBinding) {
		authorityAtCommit = binding.PollAuthority.Agent
		agentSession.disconnect()
		if err := <-serveResult; !errors.Is(err, ErrAgentDisconnected) {
			t.Fatalf("serve result during claim linearization = %v", err)
		}
		var readErr error
		afterDisconnect, readErr = controllerStore.ReadGitHubPollState(
			context.Background(),
			runtimeBinding,
			linearizationNodeID,
		)
		if readErr != nil {
			t.Fatal(readErr)
		}
	}
	githubSession := newRunnerCoordinatorFakeSession(testControllerRunnerMessage())
	coordinator := fixture.coordinator(t, stateStore, githubSession)

	if message, err := coordinator.PollOnce(ctx); !errors.Is(
		err,
		ErrGitHubAvailableUnclaimed,
	) || message != nil {
		t.Fatalf("poll across disconnect = (%#v, %v)", message, err)
	}
	if authorityAtCommit != beforeDisconnect.ClaimAuthority.Agent {
		t.Fatalf(
			"claim carried Agent authority %#v, want poll authority %#v",
			authorityAtCommit,
			beforeDisconnect.ClaimAuthority.Agent,
		)
	}
	if afterDisconnect.ClaimAuthority.Agent.Revision !=
		beforeDisconnect.ClaimAuthority.Agent.Revision+1 ||
		afterDisconnect.ClaimAuthority.Agent.NativeRunnerReady ||
		afterDisconnect.ClaimAuthority.Agent.SnapshotDigest !=
			beforeDisconnect.ClaimAuthority.Agent.SnapshotDigest {
		t.Fatalf(
			"disconnect authority transition = before %#v after %#v",
			beforeDisconnect.ClaimAuthority.Agent,
			afterDisconnect.ClaimAuthority.Agent,
		)
	}
	fixture.assertUnclaimed(t, githubSession)
	admission, err := fixture.projection.Admission(linearizationNodeID)
	if err != nil {
		t.Fatal(err)
	}
	if admission.AllowsNewCapacity {
		t.Fatalf("disconnect projection retained admission: %#v", admission)
	}

	// The full journal identity remains last-known evidence; only liveness and
	// its revision change on disconnect.
	wantDigest, err := transport.AgentSnapshotDigest(fixture.agentSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if afterDisconnect.ClaimAuthority.Agent.SnapshotDigest != wantDigest {
		t.Fatalf(
			"disconnect replaced last-known journal digest = %q, want %q",
			afterDisconnect.ClaimAuthority.Agent.SnapshotDigest,
			wantDigest,
		)
	}
}

// A lease that runs out while a poll is in flight is the other way readiness is
// lost under a claim. Neither point may create one.
func TestControllerRunnerReadinessLeaseExpiryDuringPollRejectsStaleAuthority(t *testing.T) {
	t.Run("during the long poll", func(t *testing.T) {
		fixture := newClaimLinearizationFixture(t)
		githubSession := newRunnerCoordinatorFakeSession(testControllerRunnerMessage())
		githubSession.poll = func(ctx context.Context, _ int) (*github.Message, error) {
			expireClaimLinearizationLease(t, fixture)
			// The job arrives anyway, after the readiness change has
			// interrupted the poll.
			select {
			case <-ctx.Done():
			case <-time.After(3 * time.Second):
				t.Error("lease expiry did not interrupt the long poll")
			}
			return testControllerRunnerMessage(), nil
		}
		coordinator := fixture.coordinator(t, fixture.controllerStore, githubSession)

		// An interrupted poll is not a failure: the caller re-evaluates capacity.
		if message, err := coordinator.PollOnce(context.Background()); err != nil || message != nil {
			t.Fatalf("poll across lease expiry = (%#v, %v)", message, err)
		}
		fixture.assertUnclaimed(t, githubSession)
	})

	t.Run("before the claim transaction", func(t *testing.T) {
		fixture := newClaimLinearizationFixture(t)
		githubSession := newRunnerCoordinatorFakeSession(testControllerRunnerMessage())
		stateStore := &disconnectLinearizationStore{ControllerStore: fixture.controllerStore}
		stateStore.beforeCommit = func(store.SingleSlotBinding) {
			expireClaimLinearizationLease(t, fixture)
		}
		coordinator := fixture.coordinator(t, stateStore, githubSession)

		if message, err := coordinator.PollOnce(context.Background()); !errors.Is(
			err,
			ErrGitHubAvailableUnclaimed,
		) || message != nil {
			t.Fatalf("poll across lease expiry = (%#v, %v)", message, err)
		}
		fixture.assertUnclaimed(t, githubSession)
	})
}

// expireClaimLinearizationLease runs the broker's lease callback at a point the
// test chooses and confirms the revocation reached the store.
func expireClaimLinearizationLease(t *testing.T, fixture claimLinearizationFixture) {
	t.Helper()
	actor, ok := fixture.broker.session(linearizationNodeID)
	if !ok {
		t.Error("no ready session to expire")
		return
	}
	actor.stateMu.Lock()
	generation := actor.readinessGeneration
	actor.stateMu.Unlock()
	actor.expireReadiness(generation)

	state, err := fixture.controllerStore.ReadGitHubPollState(
		context.Background(),
		fixture.runtimeBinding,
		linearizationNodeID,
	)
	if err != nil {
		t.Error(err)
		return
	}
	if state.ClaimAuthority.Agent.NativeRunnerReady {
		t.Errorf("expired lease left durable authority ready: %#v", state.ClaimAuthority.Agent)
	}
}
