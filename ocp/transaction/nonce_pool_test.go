package transaction

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	noop_metrics "github.com/code-payments/ocp-server/metrics/noop"
	"github.com/code-payments/ocp-server/ocp/common"
	ocp_data "github.com/code-payments/ocp-server/ocp/data"
	"github.com/code-payments/ocp-server/ocp/data/nonce"
	"github.com/code-payments/ocp-server/solana"
	"github.com/code-payments/ocp-server/testutil"
)

func TestLocalNoncePool(t *testing.T) {
	for _, tc := range []struct {
		name string
		tf   func(*localNoncePoolTest)
	}{
		{"HappyPath", testLocalNoncePoolHappyPath},
		{"Reload", testLocalNoncePoolReload},
		{"Refresh", testLocalNoncePoolRefresh},
		{"ReserveWithSignatureEdgeCases", testLocalNoncePoolReserveWithSignatureEdgeCases},
		{"UpdateSignature", testLocalNoncePoolUpdateSignature},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) {
				nt := newLocalNoncePoolTest(t)
				defer nt.pool.Close()
				tc.tf(nt)
			},
		)
	}
}

// TestLocalNoncePool_CloseWaitsForInFlightRefresh closes a pool while a
// refresh's claim is in flight, and checks that Close waits for it and then
// releases what it claimed along with the rest of the free list.
func TestLocalNoncePool_CloseWaitsForInFlightRefresh(t *testing.T) {
	ctx := context.Background()

	data := &heldRefreshData{
		Provider: ocp_data.NewTestDataProvider(),
		entered:  make(chan struct{}),
		returned: make(chan struct{}),
	}
	testutil.SetupRandomSubsidizer(t, data)

	const poolSize = 10

	// Half the pool is loaded by NewLocalNoncePool's synchronous initial load.
	var addresses []string
	for range poolSize / 2 {
		addresses = append(addresses, saveAvailableNonce(t, data))
	}

	pool, err := NewLocalNoncePool(
		zaptest.NewLogger(t),
		data,
		noop_metrics.NewProvider(),
		nonce.EnvironmentSolana,
		nonce.EnvironmentInstanceSolanaMainnet,
		nonce.PurposeClientIntent,
		WithNoncePoolSize(poolSize),
		WithNoncePoolRefreshPoolInterval(time.Second),
	)
	require.NoError(t, err)

	// The other half is claimed by the refresh that Close interrupts.
	for range poolSize / 2 {
		addresses = append(addresses, saveAvailableNonce(t, data))
	}

	// The pool is below its desired size, so its refresh loop calls load. The
	// claim is held until Close cancels the pool's worker context.
	<-data.entered

	require.NoError(t, pool.Close())

	select {
	case <-data.returned:
	default:
		require.FailNow(t, "Close returned before the in-flight refresh finished")
	}

	for _, address := range addresses {
		actual, err := data.GetNonce(ctx, address)
		require.NoError(t, err)
		require.Equal(t, nonce.StateAvailable, actual.State, address)
		require.Nil(t, actual.ClaimNodeID, address)
		require.Nil(t, actual.ClaimExpiresAt, address)
	}

	// Closing again is a no-op.
	require.NoError(t, pool.Close())
}

// heldRefreshData passes the pool's first nonce claim (the initial load in
// NewLocalNoncePool) straight through. It holds the second, made by the pool's
// refresh loop, until the pool's worker context is cancelled, then completes
// the claim regardless, as a store call already in flight would.
type heldRefreshData struct {
	ocp_data.Provider

	claims   atomic.Int32
	entered  chan struct{}
	returned chan struct{}
}

func (d *heldRefreshData) BatchClaimAvailableNoncesByPurpose(ctx context.Context, env nonce.Environment, instance string, purpose nonce.Purpose, limit int, nodeID string, minExpireAt, maxExpireAt time.Time) ([]*nonce.Record, error) {
	if d.claims.Add(1) != 2 {
		return d.Provider.BatchClaimAvailableNoncesByPurpose(ctx, env, instance, purpose, limit, nodeID, minExpireAt, maxExpireAt)
	}

	close(d.entered)
	defer close(d.returned)

	<-ctx.Done()
	return d.Provider.BatchClaimAvailableNoncesByPurpose(context.WithoutCancel(ctx), env, instance, purpose, limit, nodeID, minExpireAt, maxExpireAt)
}

func saveAvailableNonce(t *testing.T, data ocp_data.Provider) string {
	var bh solana.Blockhash
	rand.Read(bh[:])
	address := testutil.NewRandomAccount(t).PublicKey().ToBase58()
	require.NoError(t, data.SaveNonce(context.Background(), &nonce.Record{
		Address:             address,
		Blockhash:           base58.Encode(bh[:]),
		Authority:           common.GetSubsidizer().PublicKey().ToBase58(),
		Environment:         nonce.EnvironmentSolana,
		EnvironmentInstance: nonce.EnvironmentInstanceSolanaMainnet,
		Purpose:             nonce.PurposeClientIntent,
		State:               nonce.StateAvailable,
	}))
	return address
}

func testLocalNoncePoolHappyPath(nt *localNoncePoolTest) {
	start := time.Now()

	nt.initializeNonces(nt.pool.opts.desiredPoolSize, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent)
	nt.initializeNonces(nt.pool.opts.desiredPoolSize, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeOnDemandTransaction)
	nt.initializeNonces(nt.pool.opts.desiredPoolSize, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaDevnet, nonce.PurposeClientIntent)
	nt.initializeNonces(nt.pool.opts.desiredPoolSize, nonce.EnvironmentVm, testutil.NewRandomAccount(nt.t).PublicKey().ToBase58(), nonce.PurposeClientIntent)

	ctx := context.Background()

	// None of the refresh periods should have kicked in, so our pool is empty.
	n, err := nt.pool.GetNonce(ctx)
	require.ErrorIs(nt.t, err, ErrNoAvailableNonces)
	require.Nil(nt.t, n)

	// Manually trigger a load
	_, err = nt.pool.load(ctx, nt.pool.opts.desiredPoolSize)
	require.NoError(nt.t, err)

	// Nonces should now be claimed and available in the pool
	observed := map[string]*Nonce{}
	for i := 0; i < nt.pool.opts.desiredPoolSize; i++ {
		n, err = nt.pool.GetNonce(ctx)
		require.NoError(nt.t, err)
		require.NotNil(nt.t, n)
		require.NotContains(nt.t, observed, n.record.Address)
		require.Equal(nt.t, n.Account.PublicKey().ToBase58(), n.record.Address)
		require.Equal(nt.t, base58.Encode(n.Blockhash[:]), n.record.Blockhash)
		observed[n.record.Address] = n

		actual, err := nt.data.GetNonce(ctx, n.record.Address)
		require.NoError(nt.t, err)
		require.Equal(nt.t, actual.Environment, nonce.EnvironmentSolana)
		require.Equal(nt.t, actual.EnvironmentInstance, nonce.EnvironmentInstanceSolanaMainnet)
		require.Equal(nt.t, actual.Purpose, nonce.PurposeClientIntent)
		require.Equal(nt.t, actual.State, nonce.StateClaimed)
		require.Equal(nt.t, *actual.ClaimNodeID, nt.pool.opts.nodeID)
		require.True(nt.t, actual.ClaimExpiresAt.After(start.Add(nt.pool.opts.minExpiration)))
		require.True(nt.t, actual.ClaimExpiresAt.Before(start.Add(nt.pool.opts.maxExpiration).Add(100*time.Millisecond)))
	}

	// Underlying local pool is empty
	n, err = nt.pool.GetNonce(ctx)
	require.ErrorIs(nt.t, err, ErrNoAvailableNonces)
	require.Nil(nt.t, n)

	// Reserve some nonces with a signature
	reserved := map[string]*Nonce{}
	for k, v := range observed {
		reserved[k] = v
		signature := fmt.Sprintf("signature%d", len(reserved))
		require.NoError(nt.t, v.MarkReservedWithSignature(ctx, signature))

		actual, err := nt.data.GetNonce(ctx, v.record.Address)
		require.NoError(nt.t, err)
		require.Equal(nt.t, actual.State, nonce.StateReserved)
		require.Equal(nt.t, actual.Signature, signature)
		require.Nil(nt.t, actual.ClaimNodeID)
		require.Nil(nt.t, actual.ClaimExpiresAt)

		if len(reserved) > len(observed)/2 {
			break
		}
	}

	// Releasing back to the pool should allow us to re-use the nonces that
	// weren't reserved
	for _, v := range observed {
		v.ReleaseIfNotReserved(ctx)
	}
	clear(observed)

	for i := 0; i < nt.pool.opts.desiredPoolSize-len(reserved); i++ {
		n, err = nt.pool.GetNonce(ctx)
		require.NoError(nt.t, err)
		require.NotNil(nt.t, n)
		require.NotContains(nt.t, observed, n.record.Address)
		require.NotContains(nt.t, reserved, n.record.Address)
		observed[n.record.Address] = n
	}

	// Underlying local pool is empty
	n, err = nt.pool.GetNonce(ctx)
	require.ErrorIs(nt.t, err, ErrNoAvailableNonces)
	require.Nil(nt.t, n)

	// Releasing back to the pool will allow us to make nonces available to
	// claim
	for _, v := range observed {
		v.ReleaseIfNotReserved(ctx)
	}

	require.NoError(nt.t, nt.pool.Close())
	n, err = nt.pool.GetNonce(ctx)
	require.ErrorIs(nt.t, err, ErrNoncePoolClosed)
	require.Nil(nt.t, n)

	// Reserved nonces should stay reserved
	for _, v := range reserved {
		actual, err := nt.data.GetNonce(ctx, v.record.Address)
		require.NoError(nt.t, err)
		require.Equal(nt.t, actual.State, nonce.StateReserved)
	}
	// Claimed nonces should become available to claim by another pool
	for _, v := range observed {
		actual, err := nt.data.GetNonce(ctx, v.record.Address)
		require.NoError(nt.t, err)
		require.Equal(nt.t, actual.State, nonce.StateAvailable)
	}
}

func testLocalNoncePoolReload(nt *localNoncePoolTest) {
	ctx := context.Background()

	nt.initializeNonces(10*nt.pool.opts.desiredPoolSize, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent)

	_, err := nt.pool.load(ctx, nt.pool.opts.desiredPoolSize)
	require.NoError(nt.t, err)

	observed := map[string]*Nonce{}
	for i := 0; i < 10*nt.pool.opts.desiredPoolSize; i++ {
		n := nt.getNonceWaitingForReload(ctx, len(observed))
		require.NotNil(nt.t, n)
		require.NotContains(nt.t, observed, n.record.Address)
		require.Equal(nt.t, n.Account.PublicKey().ToBase58(), n.record.Address)
		require.Equal(nt.t, base58.Encode(n.Blockhash[:]), n.record.Blockhash)
		observed[n.record.Address] = n

		actual, err := nt.data.GetNonce(ctx, n.record.Address)
		require.NoError(nt.t, err)
		require.Equal(nt.t, actual.State, nonce.StateClaimed)
		require.Equal(nt.t, *actual.ClaimNodeID, nt.pool.opts.nodeID)
		require.True(nt.t, actual.ClaimExpiresAt.After(time.Now()))
	}
}

// reloadDeadline bounds how long a test waits for the pool's background refill.
// It's well above the test pool's refreshPoolInterval, so even a dropped refresh
// signal is covered by the timer.
const reloadDeadline = 10 * time.Second

// getNonceWaitingForReload gets a nonce from the pool, retrying while the pool
// is empty until reloadDeadline. Each GetNonce call re-signals the refill.
func (nt *localNoncePoolTest) getNonceWaitingForReload(ctx context.Context, taken int) *Nonce {
	deadline := time.Now().Add(reloadDeadline)
	for {
		n, err := nt.pool.GetNonce(ctx)
		if !errors.Is(err, ErrNoAvailableNonces) {
			require.NoError(nt.t, err)
			return n
		}
		if time.Now().After(deadline) {
			require.FailNowf(nt.t, "nonce pool did not reload", "nonce pool did not reload within %s after %d nonces were taken", reloadDeadline, taken)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func testLocalNoncePoolRefresh(nt *localNoncePoolTest) {
	ctx := context.Background()

	nt.initializeNonces(nt.pool.opts.desiredPoolSize, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent)

	_, err := nt.pool.load(ctx, nt.pool.opts.desiredPoolSize)
	require.NoError(nt.t, err)

	// Wait out the max expiration, so every nonce's claim needs to be refreshed
	// at least once
	//
	// todo: Improve test running time
	time.Sleep(2 * nt.pool.opts.maxExpiration)

	// All nonces should still be claimed and available for use
	observed := map[string]*Nonce{}
	for i := 0; i < nt.pool.opts.desiredPoolSize; i++ {
		n, err := nt.pool.GetNonce(ctx)
		require.NoError(nt.t, err)
		require.NotNil(nt.t, n)
		require.NotContains(nt.t, observed, n.record.Address)
		require.Equal(nt.t, n.Account.PublicKey().ToBase58(), n.record.Address)
		require.Equal(nt.t, base58.Encode(n.Blockhash[:]), n.record.Blockhash)
		observed[n.record.Address] = n

		actual, err := nt.data.GetNonce(ctx, n.record.Address)
		require.NoError(nt.t, err)
		require.Equal(nt.t, actual.State, nonce.StateClaimed)
		require.Equal(nt.t, *actual.ClaimNodeID, nt.pool.opts.nodeID)
		require.True(nt.t, actual.ClaimExpiresAt.After(time.Now()))
	}
}

func testLocalNoncePoolReserveWithSignatureEdgeCases(nt *localNoncePoolTest) {
	ctx := context.Background()

	nt.initializeNonces(nt.pool.opts.desiredPoolSize, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent)

	_, err := nt.pool.load(ctx, nt.pool.opts.desiredPoolSize)
	require.NoError(nt.t, err)

	n, err := nt.pool.GetNonce(ctx)
	require.NoError(nt.t, err)
	require.NotNil(nt.t, n)

	require.Error(nt.t, n.MarkReservedWithSignature(ctx, ""))
	require.NoError(nt.t, n.MarkReservedWithSignature(ctx, "signature1"))
	require.NoError(nt.t, n.MarkReservedWithSignature(ctx, "signature1"))
	require.Error(nt.t, n.MarkReservedWithSignature(ctx, "signature2"))

	actual, err := nt.data.GetNonce(ctx, n.record.Address)
	require.NoError(nt.t, err)
	require.Equal(nt.t, actual.State, nonce.StateReserved)
	require.Equal(nt.t, actual.Signature, "signature1")

	n, err = nt.pool.GetNonce(ctx)
	require.NoError(nt.t, err)
	require.NotNil(nt.t, n)

	n.record.State = nonce.StateUnknown
	n.record.ClaimNodeID = nil
	n.record.ClaimExpiresAt = nil
	require.NoError(nt.t, nt.data.SaveNonce(ctx, n.record))

	require.Error(nt.t, n.MarkReservedWithSignature(ctx, "signature3"))

	actual, err = nt.data.GetNonce(ctx, n.record.Address)
	require.NoError(nt.t, err)
	require.Equal(nt.t, actual.State, nonce.StateUnknown)
	require.Empty(nt.t, actual.Signature)
}

func testLocalNoncePoolUpdateSignature(nt *localNoncePoolTest) {
	ctx := context.Background()

	nt.initializeNonces(nt.pool.opts.desiredPoolSize, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent)

	_, err := nt.pool.load(ctx, nt.pool.opts.desiredPoolSize)
	require.NoError(nt.t, err)

	n, err := nt.pool.GetNonce(ctx)
	require.NoError(nt.t, err)
	require.NotNil(nt.t, n)

	require.Error(nt.t, UpdateNonceSignature(ctx, nt.pool.data, n.Account.PublicKey().ToBase58(), "signature", "new_signature"))

	require.NoError(nt.t, n.MarkReservedWithSignature(ctx, "signature1"))

	require.Error(nt.t, UpdateNonceSignature(ctx, nt.pool.data, n.Account.PublicKey().ToBase58(), "signature2", "signature3"))
	require.NoError(nt.t, UpdateNonceSignature(ctx, nt.pool.data, n.Account.PublicKey().ToBase58(), "signature1", "signature2"))

	actual, err := nt.data.GetNonce(ctx, n.record.Address)
	require.NoError(nt.t, err)
	require.Equal(nt.t, actual.State, nonce.StateReserved)
	require.Equal(nt.t, "signature2", actual.Signature)
}

func TestGetNonce(t *testing.T) {
	for _, tc := range []struct {
		name string
		tf   func(*getNonceTest)
	}{
		{"HappyPath", testGetNonceHappyPath},
		{"NoAvailableNonces", testGetNonceNoAvailableNonces},
		{"FiltersByEnvironmentAndPurpose", testGetNonceFiltersByEnvironmentAndPurpose},
		{"ReserveWithSignature", testGetNonceReserveWithSignature},
		{"ReleaseIfNotReserved", testGetNonceReleaseIfNotReserved},
		{"ReleaseIfNotReserved_AlreadyReserved", testGetNonceReleaseIfNotReserved_AlreadyReserved},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) {
				tc.tf(newGetNonceTest(t))
			},
		)
	}
}

func testGetNonceHappyPath(nt *getNonceTest) {
	ctx := context.Background()

	nt.initializeNonces(5, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent)

	n, err := GetNonce(ctx, nt.data, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent, "test-node", time.Minute)
	require.NoError(nt.t, err)
	require.NotNil(nt.t, n)

	// Verify the returned Nonce has correct fields
	require.NotNil(nt.t, n.Account)
	require.Equal(nt.t, n.Account.PublicKey().ToBase58(), n.record.Address)
	require.Equal(nt.t, base58.Encode(n.Blockhash[:]), n.record.Blockhash)

	// Nonce should have no pool reference
	require.Nil(nt.t, n.pool)

	// Verify DB state
	actual, err := nt.data.GetNonce(ctx, n.record.Address)
	require.NoError(nt.t, err)
	require.Equal(nt.t, nonce.StateClaimed, actual.State)
	require.Equal(nt.t, "test-node", *actual.ClaimNodeID)
	require.NotNil(nt.t, actual.ClaimExpiresAt)
}

func testGetNonceNoAvailableNonces(nt *getNonceTest) {
	ctx := context.Background()

	// No nonces initialized, should get ErrNoAvailableNonces
	_, err := GetNonce(ctx, nt.data, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent, "test-node", time.Minute)
	require.ErrorIs(nt.t, err, ErrNoAvailableNonces)
}

func testGetNonceFiltersByEnvironmentAndPurpose(nt *getNonceTest) {
	ctx := context.Background()

	// Initialize nonces only for a specific env/purpose
	nt.initializeNonces(3, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaDevnet, nonce.PurposeOnDemandTransaction)

	// Requesting a different env/purpose should fail
	_, err := GetNonce(ctx, nt.data, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent, "test-node", time.Minute)
	require.ErrorIs(nt.t, err, ErrNoAvailableNonces)

	// Requesting the correct env/purpose should succeed
	n, err := GetNonce(ctx, nt.data, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaDevnet, nonce.PurposeOnDemandTransaction, "test-node", time.Minute)
	require.NoError(nt.t, err)
	require.NotNil(nt.t, n)

	actual, err := nt.data.GetNonce(ctx, n.record.Address)
	require.NoError(nt.t, err)
	require.Equal(nt.t, nonce.EnvironmentSolana, actual.Environment)
	require.Equal(nt.t, nonce.EnvironmentInstanceSolanaDevnet, actual.EnvironmentInstance)
	require.Equal(nt.t, nonce.PurposeOnDemandTransaction, actual.Purpose)
}

func testGetNonceReserveWithSignature(nt *getNonceTest) {
	ctx := context.Background()

	nt.initializeNonces(1, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent)

	n, err := GetNonce(ctx, nt.data, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent, "test-node", time.Minute)
	require.NoError(nt.t, err)

	// Reserve with a signature
	require.NoError(nt.t, n.MarkReservedWithSignature(ctx, "test-sig"))

	actual, err := nt.data.GetNonce(ctx, n.record.Address)
	require.NoError(nt.t, err)
	require.Equal(nt.t, nonce.StateReserved, actual.State)
	require.Equal(nt.t, "test-sig", actual.Signature)
	require.Nil(nt.t, actual.ClaimNodeID)
	require.Nil(nt.t, actual.ClaimExpiresAt)
}

func testGetNonceReleaseIfNotReserved(nt *getNonceTest) {
	ctx := context.Background()

	nt.initializeNonces(1, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent)

	n, err := GetNonce(ctx, nt.data, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent, "test-node", time.Minute)
	require.NoError(nt.t, err)

	// Release without reserving — should go back to Available in DB
	n.ReleaseIfNotReserved(ctx)

	actual, err := nt.data.GetNonce(ctx, n.record.Address)
	require.NoError(nt.t, err)
	require.Equal(nt.t, nonce.StateAvailable, actual.State)
	require.Nil(nt.t, actual.ClaimNodeID)
	require.Nil(nt.t, actual.ClaimExpiresAt)
}

func testGetNonceReleaseIfNotReserved_AlreadyReserved(nt *getNonceTest) {
	ctx := context.Background()

	nt.initializeNonces(1, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent)

	n, err := GetNonce(ctx, nt.data, nonce.EnvironmentSolana, nonce.EnvironmentInstanceSolanaMainnet, nonce.PurposeClientIntent, "test-node", time.Minute)
	require.NoError(nt.t, err)

	// Reserve with signature first
	require.NoError(nt.t, n.MarkReservedWithSignature(ctx, "test-sig"))

	// Release should be a no-op since it's already reserved
	n.ReleaseIfNotReserved(ctx)

	actual, err := nt.data.GetNonce(ctx, n.record.Address)
	require.NoError(nt.t, err)
	require.Equal(nt.t, nonce.StateReserved, actual.State)
	require.Equal(nt.t, "test-sig", actual.Signature)
}

type localNoncePoolTest struct {
	t    *testing.T
	pool *LocalNoncePool
	data ocp_data.DatabaseData
}

func newLocalNoncePoolTest(t *testing.T) *localNoncePoolTest {
	log := zaptest.NewLogger(t)

	data := ocp_data.NewTestDataProvider()

	testutil.SetupRandomSubsidizer(t, data)

	pool, err := NewLocalNoncePool(
		log,
		data,
		noop_metrics.NewProvider(),
		nonce.EnvironmentSolana,
		nonce.EnvironmentInstanceSolanaMainnet,
		nonce.PurposeClientIntent,
		WithNoncePoolRefreshInterval(time.Second),
		WithNoncePoolRefreshPoolInterval(2*time.Second),
		WithNoncePoolMinExpiration(10*time.Second),
		WithNoncePoolMaxExpiration(15*time.Second),
	)
	require.NoError(t, err)

	return &localNoncePoolTest{
		t:    t,
		data: data,
		pool: pool,
	}
}

func (np *localNoncePoolTest) initializeNonces(amount int, env nonce.Environment, envInstance string, purpose nonce.Purpose) {
	for range amount {
		var bh solana.Blockhash
		rand.Read(bh[:])
		err := np.data.SaveNonce(context.Background(), &nonce.Record{
			Address:             testutil.NewRandomAccount(np.t).PublicKey().ToBase58(),
			Blockhash:           base58.Encode(bh[:]),
			Authority:           common.GetSubsidizer().PublicKey().ToBase58(),
			Environment:         env,
			EnvironmentInstance: envInstance,
			Purpose:             purpose,
			State:               nonce.StateAvailable,
		})
		require.NoError(np.t, err)
	}
}

type getNonceTest struct {
	t    *testing.T
	data ocp_data.Provider
}

func newGetNonceTest(t *testing.T) *getNonceTest {
	data := ocp_data.NewTestDataProvider()
	testutil.SetupRandomSubsidizer(t, data)
	return &getNonceTest{
		t:    t,
		data: data,
	}
}

func (nt *getNonceTest) initializeNonces(amount int, env nonce.Environment, envInstance string, purpose nonce.Purpose) {
	for range amount {
		var bh solana.Blockhash
		rand.Read(bh[:])
		err := nt.data.SaveNonce(context.Background(), &nonce.Record{
			Address:             testutil.NewRandomAccount(nt.t).PublicKey().ToBase58(),
			Blockhash:           base58.Encode(bh[:]),
			Authority:           common.GetSubsidizer().PublicKey().ToBase58(),
			Environment:         env,
			EnvironmentInstance: envInstance,
			Purpose:             purpose,
			State:               nonce.StateAvailable,
		})
		require.NoError(nt.t, err)
	}
}
