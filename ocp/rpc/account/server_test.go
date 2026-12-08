package account

import (
	"context"
	"crypto/ed25519"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	accountpb "github.com/code-payments/ocp-protobuf-api/generated/go/account/v1"
	commonpb "github.com/code-payments/ocp-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/ocp-server/currency"
	"github.com/code-payments/ocp-server/database/query"
	balance_util "github.com/code-payments/ocp-server/ocp/balance"
	"github.com/code-payments/ocp-server/ocp/common"
	currency_util "github.com/code-payments/ocp-server/ocp/currency"
	ocp_data "github.com/code-payments/ocp-server/ocp/data"
	"github.com/code-payments/ocp-server/ocp/data/account"
	"github.com/code-payments/ocp-server/ocp/data/action"
	"github.com/code-payments/ocp-server/ocp/data/balance"
	exchange_memory "github.com/code-payments/ocp-server/ocp/data/currency/exchange/memory"
	"github.com/code-payments/ocp-server/ocp/data/currency/holder"
	holder_memory "github.com/code-payments/ocp-server/ocp/data/currency/holder/memory"
	"github.com/code-payments/ocp-server/ocp/data/currency/reserve"
	reserve_memory "github.com/code-payments/ocp-server/ocp/data/currency/reserve/memory"
	"github.com/code-payments/ocp-server/ocp/data/intent"
	"github.com/code-payments/ocp-server/ocp/data/timelock"
	"github.com/code-payments/ocp-server/pointer"
	"github.com/code-payments/ocp-server/solana"
	"github.com/code-payments/ocp-server/solana/currencycreator"
	timelock_token_v1 "github.com/code-payments/ocp-server/solana/timelock/v1"
	"github.com/code-payments/ocp-server/solana/token"
	"github.com/code-payments/ocp-server/testutil"
	"github.com/code-payments/ocp-server/usdc"
)

// offlineDataProvider keeps the all-memory database of the test provider, but
// never lets a blockchain call reach a Solana endpoint. Accounts are all
// unfunded, as they are on testnet for random keys.
type offlineDataProvider struct {
	ocp_data.Provider
	t *testing.T
}

func newOfflineDataProvider(t *testing.T) ocp_data.Provider {
	return &offlineDataProvider{Provider: ocp_data.NewTestDataProvider(), t: t}
}

func (p *offlineDataProvider) unexpected(method string) error {
	p.t.Errorf("unexpected blockchain call in offline test: %s", method)
	return errors.Errorf("unexpected blockchain call: %s", method)
}

func (p *offlineDataProvider) GetBlockchainDataProvider() ocp_data.BlockchainData {
	return p
}

func (p *offlineDataProvider) GetBlockchainBalance(ctx context.Context, account string) (uint64, uint64, error) {
	return 0, 0, solana.ErrNoBalance
}

func (p *offlineDataProvider) SubmitBlockchainTransaction(ctx context.Context, tx *solana.Transaction) (solana.Signature, error) {
	return solana.Signature{}, p.unexpected("SubmitBlockchainTransaction")
}

func (p *offlineDataProvider) GetBlockchainAccountInfo(ctx context.Context, account string) (*solana.AccountInfo, uint64, error) {
	return nil, 0, p.unexpected("GetBlockchainAccountInfo")
}

func (p *offlineDataProvider) GetBlockchainAccountDataAfterBlock(ctx context.Context, account string, slot uint64) ([]byte, uint64, error) {
	return nil, 0, p.unexpected("GetBlockchainAccountDataAfterBlock")
}

func (p *offlineDataProvider) GetBlockchainBlock(ctx context.Context, slot uint64) (*solana.Block, error) {
	return nil, p.unexpected("GetBlockchainBlock")
}

func (p *offlineDataProvider) GetBlockchainHistory(ctx context.Context, account string, opts ...query.Option) ([]*solana.TransactionSignature, error) {
	return nil, p.unexpected("GetBlockchainHistory")
}

func (p *offlineDataProvider) GetBlockchainMinimumBalanceForRentExemption(ctx context.Context, size uint64) (uint64, error) {
	return 0, p.unexpected("GetBlockchainMinimumBalanceForRentExemption")
}

func (p *offlineDataProvider) GetBlockchainLatestBlockhash(ctx context.Context) (solana.Blockhash, error) {
	return solana.Blockhash{}, p.unexpected("GetBlockchainLatestBlockhash")
}

func (p *offlineDataProvider) GetBlockchainSlot(ctx context.Context) (uint64, error) {
	return 0, p.unexpected("GetBlockchainSlot")
}

func (p *offlineDataProvider) GetBlockchainTokenAccountInfo(ctx context.Context, account, mint string) (*token.Account, error) {
	return nil, p.unexpected("GetBlockchainTokenAccountInfo")
}

func (p *offlineDataProvider) GetBlockchainTransaction(ctx context.Context, sig string) (*solana.TransactionWithMeta, error) {
	return nil, p.unexpected("GetBlockchainTransaction")
}

func (p *offlineDataProvider) GetBlockchainTransactionTokenBalances(ctx context.Context, sig string) (*solana.TransactionTokenBalances, error) {
	return nil, p.unexpected("GetBlockchainTransactionTokenBalances")
}

func (p *offlineDataProvider) GetBlockchainFilteredProgramAccounts(ctx context.Context, program string, offset uint, filterValue []byte) ([]solana.ProgramAccount, uint64, error) {
	return nil, 0, p.unexpected("GetBlockchainFilteredProgramAccounts")
}

type testEnv struct {
	ctx          context.Context
	client       accountpb.AccountClient
	server       *server
	data         ocp_data.Provider
	reserveStore reserve.Store
	holderStore  holder.Store
	subsidizer   *common.Account
}

func setup(t *testing.T) (env testEnv, cleanup func()) {
	log := zaptest.NewLogger(t)

	conn, serv, err := testutil.NewServer(log)
	require.NoError(t, err)

	env.ctx = context.Background()
	env.client = accountpb.NewAccountClient(conn)
	env.data = newOfflineDataProvider(t)
	env.reserveStore = reserve_memory.New()
	env.holderStore = holder_memory.New()
	env.subsidizer = testutil.SetupRandomSubsidizer(t, env.data)

	exchangeRateStore := exchange_memory.New()
	mintDataProvider := currency_util.NewMintDataProvider(log, env.data, exchangeRateStore, env.reserveStore, env.holderStore, 0, time.Second, time.Second)
	s := NewAccountServer(log, env.data, mintDataProvider)
	env.server = s.(*server)

	serv.RegisterService(func(server *grpc.Server) {
		accountpb.RegisterAccountServer(server, s)
	})

	require.NoError(t, mintDataProvider.Start(env.ctx))

	serverCleanup, err := serv.Serve()
	require.NoError(t, err)

	cleanup = func() {
		mintDataProvider.Stop()
		serverCleanup()
	}
	return env, cleanup
}

func TestIsOcpAccount_HappyPath(t *testing.T) {
	env, cleanup := setup(t)
	defer cleanup()

	coreVmConfig := testutil.NewRandomVmConfig(t, true)
	swapVmConfig := testutil.NewRandomVmConfig(t, false)

	ownerAccount := testutil.NewRandomAccount(t)
	swapAuthorityAccount := testutil.NewRandomAccount(t)

	req := &accountpb.IsOcpAccountRequest{
		Owner: ownerAccount.ToProto(),
	}
	reqBytes, err := proto.Marshal(req)
	require.NoError(t, err)
	req.Signature = &commonpb.Signature{
		Value: ed25519.Sign(ownerAccount.PrivateKey().ToBytes(), reqBytes),
	}

	resp, err := env.client.IsOcpAccount(env.ctx, req)
	require.NoError(t, err)
	assert.Equal(t, accountpb.IsOcpAccountResponse_NOT_FOUND, resp.Result)

	// Technically an invalid reality, but SubmitIntent guarantees all or no accounts
	// are opened, which allows IsCodeAccount to do lazy checking.
	setupAccountRecords(t, env, ownerAccount, ownerAccount, coreVmConfig, 0, commonpb.AccountType_PRIMARY)
	setupAccountRecords(t, env, ownerAccount, swapAuthorityAccount, swapVmConfig, 0, commonpb.AccountType_SWAP)

	resp, err = env.client.IsOcpAccount(env.ctx, req)
	require.NoError(t, err)
	assert.Equal(t, accountpb.IsOcpAccountResponse_OK, resp.Result)
}

func TestIsOcpAccount_NotManagedByCode(t *testing.T) {
	for _, unmanagedState := range []timelock_token_v1.TimelockState{
		timelock_token_v1.StateWaitingForTimeout,
		timelock_token_v1.StateUnlocked,
	} {
		env, cleanup := setup(t)
		defer cleanup()

		coreVmConfig := testutil.NewRandomVmConfig(t, true)

		ownerAccount := testutil.NewRandomAccount(t)

		req := &accountpb.IsOcpAccountRequest{
			Owner: ownerAccount.ToProto(),
		}
		reqBytes, err := proto.Marshal(req)
		require.NoError(t, err)
		req.Signature = &commonpb.Signature{
			Value: ed25519.Sign(ownerAccount.PrivateKey().ToBytes(), reqBytes),
		}

		resp, err := env.client.IsOcpAccount(env.ctx, req)
		require.NoError(t, err)
		assert.Equal(t, accountpb.IsOcpAccountResponse_NOT_FOUND, resp.Result)

		var allAccountRecords []*common.AccountRecords
		allAccountRecords = append(allAccountRecords, setupAccountRecords(t, env, ownerAccount, ownerAccount, coreVmConfig, 0, commonpb.AccountType_PRIMARY))

		resp, err = env.client.IsOcpAccount(env.ctx, req)
		require.NoError(t, err)
		assert.Equal(t, accountpb.IsOcpAccountResponse_OK, resp.Result)

		allAccountRecords[0].Timelock.VaultState = unmanagedState
		allAccountRecords[0].Timelock.Block += 1
		require.NoError(t, env.data.SaveTimelock(env.ctx, allAccountRecords[0].Timelock))

		resp, err = env.client.IsOcpAccount(env.ctx, req)
		require.NoError(t, err)
		assert.Equal(t, accountpb.IsOcpAccountResponse_UNLOCKED_TIMELOCK_ACCOUNT, resp.Result)
	}
}

func TestGetTokenAccountInfos_UserAccounts_HappyPath(t *testing.T) {
	env, cleanup := setup(t)
	defer cleanup()

	coreVmConfig := testutil.NewRandomVmConfig(t, true)
	swapVmConfig := testutil.NewRandomVmConfig(t, false)
	jeffyMint := testutil.SetupLaunchpadCurrency(t, env.data, env.reserveStore, env.holderStore)
	jeffyVmConfig, err := common.GetVmConfigForMint(env.ctx, env.data, jeffyMint)
	require.NoError(t, err)

	ownerAccount := testutil.NewRandomAccount(t)

	req := &accountpb.GetTokenAccountInfosRequest{
		Owner: ownerAccount.ToProto(),
	}
	reqBytes, err := proto.Marshal(req)
	require.NoError(t, err)
	req.Signature = &commonpb.Signature{
		Value: ed25519.Sign(ownerAccount.PrivateKey().ToBytes(), reqBytes),
	}

	poolAuthority1 := testutil.NewRandomAccount(t)
	poolAuthority2 := testutil.NewRandomAccount(t)
	swapAuthority := testutil.NewRandomAccount(t)

	primaryCoreMintAccountRecords := setupAccountRecords(t, env, ownerAccount, ownerAccount, coreVmConfig, 0, commonpb.AccountType_PRIMARY)
	pool1CoreMintAccountRecords := setupAccountRecords(t, env, ownerAccount, poolAuthority1, coreVmConfig, 0, commonpb.AccountType_POOL)
	pool2CoreMintAccountRecords := setupAccountRecords(t, env, ownerAccount, poolAuthority2, coreVmConfig, 1, commonpb.AccountType_POOL)
	primaryJeffyMintAccountRecords := setupAccountRecords(t, env, ownerAccount, ownerAccount, jeffyVmConfig, 0, commonpb.AccountType_PRIMARY)
	setupAccountRecords(t, env, ownerAccount, swapAuthority, swapVmConfig, 0, commonpb.AccountType_SWAP)

	setupCachedBalance(t, env, primaryCoreMintAccountRecords, common.ToCoreMintQuarks(42))
	setupCachedBalance(t, env, pool1CoreMintAccountRecords, common.ToCoreMintQuarks(88))
	setupCachedBalance(t, env, pool2CoreMintAccountRecords, common.ToCoreMintQuarks(123))
	setupCachedBalance(t, env, primaryJeffyMintAccountRecords, currencycreator.ToQuarks(98765))

	resp, err := env.client.GetTokenAccountInfos(env.ctx, req)
	require.NoError(t, err)
	assert.Equal(t, accountpb.GetTokenAccountInfosResponse_OK, resp.Result)
	assert.Len(t, resp.TokenAccountInfos, 6)

	usdcMint, err := common.NewAccountFromPublicKeyString(usdc.Mint)
	require.NoError(t, err)
	usdcAta, err := ownerAccount.ToAssociatedTokenAccount(usdcMint)
	require.NoError(t, err)
	usdcAtaInfo, ok := resp.TokenAccountInfos[usdcAta.PublicKey().ToBase58()]
	require.True(t, ok)
	assert.Equal(t, commonpb.AccountType_ASSOCIATED_TOKEN_ACCOUNT, usdcAtaInfo.AccountType)
	assert.Equal(t, ownerAccount.PublicKey().ToBytes(), usdcAtaInfo.Owner.Value)
	assert.Equal(t, ownerAccount.PublicKey().ToBytes(), usdcAtaInfo.Authority.Value)
	assert.Equal(t, usdcMint.PublicKey().ToBytes(), usdcAtaInfo.Mint.Value)
	assert.Equal(t, accountpb.TokenAccountInfo_BALANCE_SOURCE_BLOCKCHAIN, usdcAtaInfo.BalanceSource)
	assert.Equal(t, accountpb.TokenAccountInfo_MANAGEMENT_STATE_NONE, usdcAtaInfo.ManagementState)
	assert.Equal(t, accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_UNKNOWN, usdcAtaInfo.BlockchainState)
	require.NotNil(t, usdcAtaInfo.MintMetadata)
	assert.Equal(t, usdcMint.PublicKey().ToBytes(), usdcAtaInfo.MintMetadata.Address.Value)
	assert.EqualValues(t, usdc.Decimals, usdcAtaInfo.MintMetadata.Decimals)
	assert.Equal(t, usdc.Name, usdcAtaInfo.MintMetadata.Name)
	assert.Equal(t, usdc.Symbol, usdcAtaInfo.MintMetadata.Symbol)
	assert.Nil(t, usdcAtaInfo.MintMetadata.VmMetadata)
	assert.Nil(t, usdcAtaInfo.MintMetadata.LaunchpadMetadata)
	assert.Nil(t, usdcAtaInfo.LiveReserveState)

	for _, tc := range []struct {
		authority *common.Account
		vmConfigs []*common.VmConfig
	}{
		{ownerAccount, []*common.VmConfig{coreVmConfig, jeffyVmConfig}},
		{poolAuthority1, []*common.VmConfig{coreVmConfig}},
		{poolAuthority2, []*common.VmConfig{coreVmConfig}},
		{swapAuthority, []*common.VmConfig{swapVmConfig}},
	} {
		for _, vmConfig := range tc.vmConfigs {
			var tokenAccount *common.Account
			if tc.authority.PublicKey().ToBase58() == swapAuthority.PublicKey().ToBase58() {
				tokenAccount, err = tc.authority.ToAssociatedTokenAccount(vmConfig.Mint)
				require.NoError(t, err)
			} else {
				timelockAccounts, err := tc.authority.GetTimelockAccounts(vmConfig)
				require.NoError(t, err)
				tokenAccount = timelockAccounts.Vault
			}

			accountInfo, ok := resp.TokenAccountInfos[tokenAccount.PublicKey().ToBase58()]
			require.True(t, ok)

			assert.Equal(t, tokenAccount.PublicKey().ToBytes(), accountInfo.Address.Value)
			assert.Equal(t, ownerAccount.PublicKey().ToBytes(), accountInfo.Owner.Value)
			assert.Equal(t, tc.authority.PublicKey().ToBytes(), accountInfo.Authority.Value)
			assert.Equal(t, vmConfig.Mint.PublicKey().ToBytes(), accountInfo.Mint.Value)

			switch tc.authority.PublicKey().ToBase58() {
			case ownerAccount.PublicKey().ToBase58():
				assert.Equal(t, commonpb.AccountType_PRIMARY, accountInfo.AccountType)
				assert.EqualValues(t, 0, accountInfo.Index)
				switch vmConfig.Mint.PublicKey().ToBase58() {
				case common.CoreMintAccount.PublicKey().ToBase58():
					assert.EqualValues(t, common.ToCoreMintQuarks(42), accountInfo.Balance)
				case jeffyVmConfig.Mint.PublicKey().ToBase58():
					assert.EqualValues(t, currencycreator.ToQuarks(98765), accountInfo.Balance)
				default:
					require.Fail(t, "unexpected mint")
				}
			case swapAuthority.PublicKey().ToBase58():
				assert.Equal(t, commonpb.AccountType_SWAP, accountInfo.AccountType)
				assert.EqualValues(t, 0, accountInfo.Index)
				assert.EqualValues(t, 0, accountInfo.Balance)
			case poolAuthority1.PublicKey().ToBase58():
				assert.Equal(t, commonpb.AccountType_POOL, accountInfo.AccountType)
				assert.EqualValues(t, 0, accountInfo.Index)
				assert.EqualValues(t, common.ToCoreMintQuarks(88), accountInfo.Balance)
			case poolAuthority2.PublicKey().ToBase58():
				assert.Equal(t, commonpb.AccountType_POOL, accountInfo.AccountType)
				assert.EqualValues(t, 1, accountInfo.Index)
				assert.EqualValues(t, common.ToCoreMintQuarks(123), accountInfo.Balance)
			default:
				require.Fail(t, "unexpected authority")
			}

			if accountInfo.AccountType == commonpb.AccountType_SWAP {
				assert.Equal(t, accountpb.TokenAccountInfo_BALANCE_SOURCE_BLOCKCHAIN, accountInfo.BalanceSource)
				assert.Equal(t, accountpb.TokenAccountInfo_MANAGEMENT_STATE_NONE, accountInfo.ManagementState)
				assert.Equal(t, accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_UNKNOWN, accountInfo.BlockchainState)
			} else {
				assert.Equal(t, accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE, accountInfo.BalanceSource)
				assert.Equal(t, accountpb.TokenAccountInfo_MANAGEMENT_STATE_LOCKED, accountInfo.ManagementState)
				assert.Equal(t, accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS, accountInfo.BlockchainState)
			}

			assert.Equal(t, accountpb.TokenAccountInfo_CLAIM_STATE_UNKNOWN, accountInfo.ClaimState)
			assert.Nil(t, accountInfo.OriginalExchangeData)

			if tc.authority.PublicKey().ToBase58() == swapAuthority.PublicKey().ToBase58() {
				require.Nil(t, accountInfo.MintMetadata)
				require.Nil(t, accountInfo.LiveReserveState)
			} else {
				require.NotNil(t, accountInfo.MintMetadata)
				assert.Equal(t, vmConfig.Mint.PublicKey().ToBytes(), accountInfo.MintMetadata.Address.Value)
				assert.NotNil(t, accountInfo.MintMetadata.VmMetadata)

				if common.IsCoreMint(vmConfig.Mint) {
					assert.Nil(t, accountInfo.MintMetadata.LaunchpadMetadata)
					assert.Nil(t, accountInfo.LiveReserveState)
				} else {
					assert.NotNil(t, accountInfo.MintMetadata.LaunchpadMetadata)
					require.NotNil(t, accountInfo.LiveReserveState)
					assert.Equal(t, vmConfig.Mint.PublicKey().ToBytes(), accountInfo.LiveReserveState.ReserveState.Mint.Value)
					assert.NotNil(t, accountInfo.LiveReserveState.Signature)
				}
			}
		}
	}

	// The server marks primary accounts for deposit sync in a goroutine on purpose, so it
	// doesn't delay the response. Wait, bounded, for that write to land before asserting on it.
	var primaryAccountInfoRecordsByMint map[string]*account.Record
	require.Eventually(t, func() bool {
		records, err := env.data.GetLatestAccountInfoByOwnerAddressAndType(env.ctx, ownerAccount.PublicKey().ToBase58(), commonpb.AccountType_PRIMARY)
		if err != nil {
			return false
		}
		core, ok := records[common.CoreMintAccount.PublicKey().ToBase58()]
		if !ok || !core.RequiresDepositSync {
			return false
		}
		jeffy, ok := records[jeffyVmConfig.Mint.PublicKey().ToBase58()]
		if !ok || !jeffy.RequiresDepositSync {
			return false
		}
		primaryAccountInfoRecordsByMint = records
		return true
	}, 5*time.Second, 5*time.Millisecond)
	assert.True(t, primaryAccountInfoRecordsByMint[common.CoreMintAccount.PublicKey().ToBase58()].RequiresDepositSync)
	assert.True(t, primaryAccountInfoRecordsByMint[jeffyVmConfig.Mint.PublicKey().ToBase58()].RequiresDepositSync)
}

func TestGetTokenAccountInfos_RemoteSendGiftCard_HappyPath(t *testing.T) {
	env, cleanup := setup(t)
	defer cleanup()

	mint := testutil.SetupLaunchpadCurrency(t, env.data, env.reserveStore, env.holderStore)
	vmConfig, err := common.GetVmConfigForMint(env.ctx, env.data, mint)
	require.NoError(t, err)

	// Test cases represent main iterations of a gift card account's state throughout
	// its lifecycle. All states beyond claimed status are not fully tested here and
	// are done elsewhere.
	for _, tc := range []struct {
		balance                  uint64
		timelockState            timelock_token_v1.TimelockState
		simulateClaimInCode      bool
		simulateAutoReturnInCode bool
		expectedBalanceSource    accountpb.TokenAccountInfo_BalanceSource
		expectedBlockchainState  accountpb.TokenAccountInfo_BlockchainState
		expectedManagementState  accountpb.TokenAccountInfo_ManagementState
		expectedClaimState       accountpb.TokenAccountInfo_ClaimState
	}{
		{
			balance:                  0,
			timelockState:            timelock_token_v1.StateLocked,
			simulateClaimInCode:      false,
			simulateAutoReturnInCode: false,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_LOCKED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED,
		},
		{
			balance:                  0,
			timelockState:            timelock_token_v1.StateClosed,
			simulateClaimInCode:      false,
			simulateAutoReturnInCode: false,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_DOES_NOT_EXIST,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_CLOSED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED,
		},
		{
			balance:                  0,
			timelockState:            timelock_token_v1.StateUnlocked,
			simulateClaimInCode:      false,
			simulateAutoReturnInCode: false,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_UNKNOWN,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_UNLOCKED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_UNKNOWN,
		},
		{
			balance:                  42,
			timelockState:            timelock_token_v1.StateLocked,
			simulateClaimInCode:      false,
			simulateAutoReturnInCode: false,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_LOCKED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_NOT_CLAIMED,
		},
		{
			balance:                  42,
			timelockState:            timelock_token_v1.StateClosed,
			simulateClaimInCode:      false,
			simulateAutoReturnInCode: false,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_DOES_NOT_EXIST,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_CLOSED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED,
		},
		{
			balance:                  42,
			timelockState:            timelock_token_v1.StateLocked,
			simulateClaimInCode:      true,
			simulateAutoReturnInCode: false,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_LOCKED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED,
		},
		{
			balance:                  42,
			timelockState:            timelock_token_v1.StateUnlocked,
			simulateClaimInCode:      true,
			simulateAutoReturnInCode: false,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_UNLOCKED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED,
		},
		{
			balance:                  42,
			timelockState:            timelock_token_v1.StateClosed,
			simulateClaimInCode:      true,
			simulateAutoReturnInCode: false,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_DOES_NOT_EXIST,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_CLOSED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED,
		},
		{
			balance:                  42,
			timelockState:            timelock_token_v1.StateLocked,
			simulateClaimInCode:      false,
			simulateAutoReturnInCode: true,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_LOCKED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED,
		},
		{
			balance:                  42,
			timelockState:            timelock_token_v1.StateUnlocked,
			simulateClaimInCode:      false,
			simulateAutoReturnInCode: true,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_UNLOCKED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED,
		},
		{
			balance:                  42,
			timelockState:            timelock_token_v1.StateClosed,
			simulateClaimInCode:      false,
			simulateAutoReturnInCode: true,
			expectedBalanceSource:    accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE,
			expectedBlockchainState:  accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_DOES_NOT_EXIST,
			expectedManagementState:  accountpb.TokenAccountInfo_MANAGEMENT_STATE_CLOSED,
			expectedClaimState:       accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED,
		},
	} {
		giftCardIssuerOwnerAccount := testutil.NewRandomAccount(t)
		giftCardOwnerAccount := testutil.NewRandomAccount(t)

		accountRecords := setupAccountRecords(t, env, giftCardOwnerAccount, giftCardOwnerAccount, vmConfig, 0, commonpb.AccountType_REMOTE_SEND_GIFT_CARD)

		giftCardIssuedIntentRecord := &intent.Record{
			IntentId:   testutil.NewRandomAccount(t).PublicKey().ToBase58(),
			IntentType: intent.SendPublicPayment,

			MintAccount: mint.PublicKey().ToBase58(),

			InitiatorOwnerAccount: giftCardIssuerOwnerAccount.PublicKey().ToBase58(),

			SendPublicPaymentMetadata: &intent.SendPublicPaymentMetadata{
				DestinationTokenAccount: accountRecords.General.TokenAccount,
				Quantity:                common.ToCoreMintQuarks(10),

				ExchangeCurrency: currency.CAD,
				ExchangeRate:     1.23,
				NativeAmount:     12.3,
				UsdMarketValue:   24.6,

				IsWithdrawal:   false,
				IsIndirectSend: true,
			},

			State: intent.StatePending,
		}
		require.NoError(t, env.data.SaveIntent(env.ctx, giftCardIssuedIntentRecord))

		if tc.balance > 0 {
			setupCachedBalance(t, env, accountRecords, tc.balance)
		}

		autoReturnActionRecord := &action.Record{
			Intent:     testutil.NewRandomAccount(t).PublicKey().ToBase58(),
			IntentType: intent.SendPublicPayment,

			ActionId:   0,
			ActionType: action.NoPrivacyWithdraw,

			Source:      accountRecords.General.TokenAccount,
			Destination: pointer.String("primary"),
			Quantity:    nil,

			State: action.StateUnknown,
		}
		if tc.simulateAutoReturnInCode {
			autoReturnActionRecord.State = action.StatePending
		}
		require.NoError(t, env.data.PutAllActions(env.ctx, autoReturnActionRecord))

		if tc.simulateClaimInCode {
			claimActionRecord := &action.Record{
				Intent:     testutil.NewRandomAccount(t).PublicKey().ToBase58(),
				IntentType: intent.ReceivePaymentsPublicly,

				ActionId:   0,
				ActionType: action.NoPrivacyWithdraw,

				Source:      accountRecords.General.TokenAccount,
				Destination: pointer.String("destination"),
				Quantity:    pointer.Uint64(tc.balance - 1), // Explicitly less than the actual balance

				State: action.StatePending,
			}
			require.NoError(t, env.data.PutAllActions(env.ctx, claimActionRecord))
		}

		setTimelockState(t, env, accountRecords, tc.timelockState)

		for _, requestingOwnerAccount := range []*common.Account{
			nil,
			testutil.NewRandomAccount(t),
			giftCardIssuerOwnerAccount,
		} {
			timelockAccounts, err := giftCardOwnerAccount.GetTimelockAccounts(vmConfig)
			require.NoError(t, err)

			req := &accountpb.GetTokenAccountInfosRequest{
				Owner: giftCardOwnerAccount.ToProto(),
			}
			if requestingOwnerAccount != nil {
				req.RequestingOwner = requestingOwnerAccount.ToProto()
			}
			reqBytes, err := proto.Marshal(req)
			require.NoError(t, err)
			sig1 := &commonpb.Signature{
				Value: ed25519.Sign(giftCardOwnerAccount.PrivateKey().ToBytes(), reqBytes),
			}
			if requestingOwnerAccount != nil {
				sig2 := &commonpb.Signature{
					Value: ed25519.Sign(requestingOwnerAccount.PrivateKey().ToBytes(), reqBytes),
				}
				req.RequestingOwnerSignature = sig2
			}
			req.Signature = sig1

			resp, err := env.client.GetTokenAccountInfos(env.ctx, req)
			require.NoError(t, err)
			assert.Equal(t, accountpb.GetTokenAccountInfosResponse_OK, resp.Result)
			assert.Len(t, resp.TokenAccountInfos, 1)

			accountInfo, ok := resp.TokenAccountInfos[timelockAccounts.Vault.PublicKey().ToBase58()]
			require.True(t, ok)

			assert.Equal(t, commonpb.AccountType_REMOTE_SEND_GIFT_CARD, accountInfo.AccountType)
			assert.Equal(t, giftCardOwnerAccount.PublicKey().ToBytes(), accountInfo.Owner.Value)
			assert.Equal(t, giftCardOwnerAccount.PublicKey().ToBytes(), accountInfo.Authority.Value)
			assert.Equal(t, timelockAccounts.Vault.PublicKey().ToBytes(), accountInfo.Address.Value)
			assert.Equal(t, vmConfig.Mint.PublicKey().ToBytes(), accountInfo.Mint.Value)
			assert.EqualValues(t, 0, accountInfo.Index)

			assert.Equal(t, tc.expectedBalanceSource, accountInfo.BalanceSource)
			if tc.simulateClaimInCode || tc.simulateAutoReturnInCode || tc.expectedClaimState == accountpb.TokenAccountInfo_CLAIM_STATE_CLAIMED || tc.expectedClaimState == accountpb.TokenAccountInfo_CLAIM_STATE_EXPIRED {
				assert.EqualValues(t, 0, accountInfo.Balance)
			} else if tc.expectedBalanceSource == accountpb.TokenAccountInfo_BALANCE_SOURCE_CACHE {
				assert.EqualValues(t, tc.balance, accountInfo.Balance)
			} else {
				assert.EqualValues(t, 0, accountInfo.Balance)
			}

			assert.Equal(t, tc.expectedManagementState, accountInfo.ManagementState)
			assert.Equal(t, tc.expectedBlockchainState, accountInfo.BlockchainState)
			assert.Equal(t, tc.expectedClaimState, accountInfo.ClaimState)

			require.NotNil(t, accountInfo.OriginalExchangeData)
			assert.EqualValues(t, giftCardIssuedIntentRecord.SendPublicPaymentMetadata.ExchangeCurrency, accountInfo.OriginalExchangeData.Currency)
			assert.Equal(t, giftCardIssuedIntentRecord.SendPublicPaymentMetadata.ExchangeRate, accountInfo.OriginalExchangeData.ExchangeRate)
			assert.Equal(t, giftCardIssuedIntentRecord.SendPublicPaymentMetadata.NativeAmount, accountInfo.OriginalExchangeData.NativeAmount)
			assert.Equal(t, giftCardIssuedIntentRecord.SendPublicPaymentMetadata.Quantity, accountInfo.OriginalExchangeData.Quarks)
			assert.Equal(t, vmConfig.Mint.PublicKey().ToBytes(), accountInfo.OriginalExchangeData.Mint.Value)

			assert.Equal(t, requestingOwnerAccount != nil && requestingOwnerAccount == giftCardIssuerOwnerAccount, accountInfo.IsGiftCardIssuer)

			require.NotNil(t, accountInfo.MintMetadata)
			assert.Equal(t, vmConfig.Mint.PublicKey().ToBytes(), accountInfo.MintMetadata.Address.Value)
			assert.NotNil(t, accountInfo.MintMetadata.VmMetadata)
			assert.NotNil(t, accountInfo.MintMetadata.LaunchpadMetadata)

			require.NotNil(t, accountInfo.LiveReserveState)
			assert.Equal(t, vmConfig.Mint.PublicKey().ToBytes(), accountInfo.LiveReserveState.ReserveState.Mint.Value)
			assert.NotNil(t, accountInfo.LiveReserveState.Signature)

			accountInfoRecordsByMint, err := env.data.GetLatestAccountInfoByOwnerAddressAndType(env.ctx, giftCardOwnerAccount.PublicKey().ToBase58(), commonpb.AccountType_REMOTE_SEND_GIFT_CARD)
			require.NoError(t, err)
			assert.False(t, accountInfoRecordsByMint[vmConfig.Mint.PublicKey().ToBase58()].RequiresDepositSync)
		}
	}
}

func TestGetTokenAccountInfos_BlockchainState(t *testing.T) {
	env, cleanup := setup(t)
	defer cleanup()

	coreVmConfig := testutil.NewRandomVmConfig(t, true)

	for _, tc := range []struct {
		timelockState timelock_token_v1.TimelockState
		expected      accountpb.TokenAccountInfo_BlockchainState
	}{
		{timelock_token_v1.StateUnknown, accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_DOES_NOT_EXIST},
		{timelock_token_v1.StateUnlocked, accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS},
		{timelock_token_v1.StateWaitingForTimeout, accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS},
		{timelock_token_v1.StateLocked, accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_EXISTS},
		{timelock_token_v1.StateClosed, accountpb.TokenAccountInfo_BLOCKCHAIN_STATE_DOES_NOT_EXIST},
	} {
		ownerAccount := testutil.NewRandomAccount(t)

		req := &accountpb.GetTokenAccountInfosRequest{
			Owner: ownerAccount.ToProto(),
		}
		reqBytes, err := proto.Marshal(req)
		require.NoError(t, err)
		req.Signature = &commonpb.Signature{
			Value: ed25519.Sign(ownerAccount.PrivateKey().ToBytes(), reqBytes),
		}

		accountRecords := getDefaultTestAccountRecords(t, ownerAccount, ownerAccount, coreVmConfig, 0, commonpb.AccountType_PRIMARY)
		require.NoError(t, env.data.CreateAccountInfo(env.ctx, accountRecords.General))
		require.NoError(t, balance_util.CreateRecordInTx(env.ctx, env.data, accountRecords.General))
		setTimelockState(t, env, accountRecords, tc.timelockState)

		resp, err := env.client.GetTokenAccountInfos(env.ctx, req)
		require.NoError(t, err)
		assert.Equal(t, accountpb.GetTokenAccountInfosResponse_OK, resp.Result)
		assert.Len(t, resp.TokenAccountInfos, 2)

		accountInfo, ok := resp.TokenAccountInfos[accountRecords.Timelock.VaultAddress]
		require.True(t, ok)
		assert.Equal(t, tc.expected, accountInfo.BlockchainState)
	}
}

func TestGetTokenAccountInfos_ManagementState(t *testing.T) {
	env, cleanup := setup(t)
	defer cleanup()

	coreVmConfig := testutil.NewRandomVmConfig(t, true)

	for _, tc := range []struct {
		timelockState timelock_token_v1.TimelockState
		block         uint64
		expected      accountpb.TokenAccountInfo_ManagementState
	}{
		{
			timelockState: timelock_token_v1.StateUnknown,
			block:         0,
			expected:      accountpb.TokenAccountInfo_MANAGEMENT_STATE_LOCKED,
		},
		{timelockState: timelock_token_v1.StateUnknown,
			block:    1,
			expected: accountpb.TokenAccountInfo_MANAGEMENT_STATE_UNKNOWN,
		},
		{timelockState: timelock_token_v1.StateUnlocked,
			block:    2,
			expected: accountpb.TokenAccountInfo_MANAGEMENT_STATE_UNLOCKED,
		},
		{
			timelockState: timelock_token_v1.StateWaitingForTimeout,
			block:         3,
			expected:      accountpb.TokenAccountInfo_MANAGEMENT_STATE_UNLOCKING,
		},
		{
			timelockState: timelock_token_v1.StateLocked,
			block:         4,
			expected:      accountpb.TokenAccountInfo_MANAGEMENT_STATE_LOCKED,
		},
		{
			timelockState: timelock_token_v1.StateClosed,
			block:         5,
			expected:      accountpb.TokenAccountInfo_MANAGEMENT_STATE_CLOSED,
		},
	} {
		ownerAccount := testutil.NewRandomAccount(t)

		req := &accountpb.GetTokenAccountInfosRequest{
			Owner: ownerAccount.ToProto(),
		}
		reqBytes, err := proto.Marshal(req)
		require.NoError(t, err)
		req.Signature = &commonpb.Signature{
			Value: ed25519.Sign(ownerAccount.PrivateKey().ToBytes(), reqBytes),
		}

		accountRecords := getDefaultTestAccountRecords(t, ownerAccount, ownerAccount, coreVmConfig, 0, commonpb.AccountType_PRIMARY)
		accountRecords.Timelock.VaultState = tc.timelockState
		accountRecords.Timelock.Block = tc.block
		require.NoError(t, env.data.CreateAccountInfo(env.ctx, accountRecords.General))
		require.NoError(t, balance_util.CreateRecordInTx(env.ctx, env.data, accountRecords.General))
		require.NoError(t, env.data.SaveTimelock(env.ctx, accountRecords.Timelock))
		if !accountRecords.Timelock.IsLocked() {
			require.NoError(t, env.data.MarkBalanceAsUnlocked(env.ctx, accountRecords.General.TokenAccount))
		}

		resp, err := env.client.GetTokenAccountInfos(env.ctx, req)
		require.NoError(t, err)
		assert.Equal(t, accountpb.GetTokenAccountInfosResponse_OK, resp.Result)
		assert.Len(t, resp.TokenAccountInfos, 2)

		accountInfo, ok := resp.TokenAccountInfos[accountRecords.Timelock.VaultAddress]
		require.True(t, ok)
		assert.Equal(t, tc.expected, accountInfo.ManagementState)
	}
}

func TestGetTokenAccountInfos_NoTokenAccounts(t *testing.T) {
	env, cleanup := setup(t)
	defer cleanup()

	ownerAccount := testutil.NewRandomAccount(t)

	req := &accountpb.GetTokenAccountInfosRequest{
		Owner: ownerAccount.ToProto(),
	}
	reqBytes, err := proto.Marshal(req)
	require.NoError(t, err)
	req.Signature = &commonpb.Signature{
		Value: ed25519.Sign(ownerAccount.PrivateKey().ToBytes(), reqBytes),
	}

	resp, err := env.client.GetTokenAccountInfos(env.ctx, req)
	require.NoError(t, err)
	assert.Equal(t, accountpb.GetTokenAccountInfosResponse_NOT_FOUND, resp.Result)
	assert.Empty(t, resp.TokenAccountInfos)
}

func TestUnauthenticatedRPC(t *testing.T) {
	env, cleanup := setup(t)
	defer cleanup()

	ownerAccount := testutil.NewRandomAccount(t)
	requestingOwnerAccount := testutil.NewRandomAccount(t)
	maliciousAccount := testutil.NewRandomAccount(t)

	isCodeAccountReq := &accountpb.IsOcpAccountRequest{
		Owner: ownerAccount.ToProto(),
	}
	reqBytes, err := proto.Marshal(isCodeAccountReq)
	require.NoError(t, err)
	isCodeAccountReq.Signature = &commonpb.Signature{
		Value: ed25519.Sign(maliciousAccount.PrivateKey().ToBytes(), reqBytes),
	}

	_, err = env.client.IsOcpAccount(env.ctx, isCodeAccountReq)
	testutil.AssertStatusErrorWithCode(t, err, codes.Unauthenticated)

	getTokenAccountInfosReq := &accountpb.GetTokenAccountInfosRequest{
		Owner: ownerAccount.ToProto(),
	}
	reqBytes, err = proto.Marshal(getTokenAccountInfosReq)
	require.NoError(t, err)
	getTokenAccountInfosReq.Signature = &commonpb.Signature{
		Value: ed25519.Sign(maliciousAccount.PrivateKey().ToBytes(), reqBytes),
	}

	_, err = env.client.GetTokenAccountInfos(env.ctx, getTokenAccountInfosReq)
	testutil.AssertStatusErrorWithCode(t, err, codes.Unauthenticated)

	getTokenAccountInfosReq = &accountpb.GetTokenAccountInfosRequest{
		Owner:           ownerAccount.ToProto(),
		RequestingOwner: requestingOwnerAccount.ToProto(),
	}
	reqBytes, err = proto.Marshal(getTokenAccountInfosReq)
	require.NoError(t, err)
	getTokenAccountInfosReq.Signature = &commonpb.Signature{
		Value: ed25519.Sign(ownerAccount.PrivateKey().ToBytes(), reqBytes),
	}

	_, err = env.client.GetTokenAccountInfos(env.ctx, getTokenAccountInfosReq)
	testutil.AssertStatusErrorWithCode(t, err, codes.Unauthenticated)

	getTokenAccountInfosReq = &accountpb.GetTokenAccountInfosRequest{
		Owner:           ownerAccount.ToProto(),
		RequestingOwner: requestingOwnerAccount.ToProto(),
	}
	reqBytes, err = proto.Marshal(getTokenAccountInfosReq)
	require.NoError(t, err)
	sig1 := &commonpb.Signature{
		Value: ed25519.Sign(ownerAccount.PrivateKey().ToBytes(), reqBytes),
	}
	sig2 := &commonpb.Signature{
		Value: ed25519.Sign(maliciousAccount.PrivateKey().ToBytes(), reqBytes),
	}
	getTokenAccountInfosReq.Signature = sig1
	getTokenAccountInfosReq.RequestingOwnerSignature = sig2

	_, err = env.client.GetTokenAccountInfos(env.ctx, getTokenAccountInfosReq)
	testutil.AssertStatusErrorWithCode(t, err, codes.Unauthenticated)
}

func setupAccountRecords(t *testing.T, env testEnv, ownerAccount, authorityAccount *common.Account, vmConfig *common.VmConfig, index uint64, accountType commonpb.AccountType) *common.AccountRecords {
	accountRecords := getDefaultTestAccountRecords(t, ownerAccount, authorityAccount, vmConfig, index, accountType)

	require.NoError(t, env.data.CreateAccountInfo(env.ctx, accountRecords.General))
	require.NoError(t, balance_util.CreateRecordInTx(env.ctx, env.data, accountRecords.General))

	if accountRecords.IsTimelock() {
		accountRecords.Timelock.VaultState = timelock_token_v1.StateLocked
		accountRecords.Timelock.Block += 1
		require.NoError(t, env.data.SaveTimelock(env.ctx, accountRecords.Timelock))
	}

	return accountRecords
}

func getDefaultTestAccountRecords(t *testing.T, ownerAccount, authorityAccount *common.Account, vmConfig *common.VmConfig, index uint64, accountType commonpb.AccountType) *common.AccountRecords {
	var tokenAccount *common.Account
	var timelockRecord *timelock.Record
	var err error

	if accountType == commonpb.AccountType_SWAP {
		tokenAccount, err = authorityAccount.ToAssociatedTokenAccount(vmConfig.Mint)
		require.NoError(t, err)
	} else {
		timelockAccounts, err := authorityAccount.GetTimelockAccounts(vmConfig)
		require.NoError(t, err)
		timelockRecord = timelockAccounts.ToDBRecord()

		tokenAccount = timelockAccounts.Vault
	}

	accountInfoRecord := &account.Record{
		OwnerAccount:     ownerAccount.PublicKey().ToBase58(),
		AuthorityAccount: authorityAccount.PublicKey().ToBase58(),
		TokenAccount:     tokenAccount.PublicKey().ToBase58(),
		MintAccount:      vmConfig.Mint.PublicKey().ToBase58(),

		AccountType: accountType,

		Index: index,
	}

	return &common.AccountRecords{
		General:  accountInfoRecord,
		Timelock: timelockRecord,
	}
}

// setTimelockState transitions a vault the way the geyser worker does, moving
// the ledger record's lock state with it so the two can't disagree.
func setTimelockState(t *testing.T, env testEnv, accountRecords *common.AccountRecords, state timelock_token_v1.TimelockState) {
	accountRecords.Timelock.VaultState = state
	accountRecords.Timelock.Block += 1
	require.NoError(t, env.data.SaveTimelock(env.ctx, accountRecords.Timelock))

	if !accountRecords.Timelock.IsLocked() {
		require.NoError(t, env.data.MarkBalanceAsUnlocked(env.ctx, accountRecords.General.TokenAccount))
	}
}

func setupCachedBalance(t *testing.T, env testEnv, accountRecords *common.AccountRecords, quarks uint64) {
	require.NoError(t, balance_util.ApplyDeltasInTx(env.ctx, env.data, &balance.Delta{
		TokenAccount: accountRecords.General.TokenAccount,
		Kind:         balance.DeltaCredit,
		Quarks:       quarks,
	}))
}
