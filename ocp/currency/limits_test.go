package currency

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/ocp-server/ocp/common"
	"github.com/code-payments/ocp-server/solana/currencycreator"
	"github.com/code-payments/ocp-server/usdc"
)

func TestGetMaxQuarks(t *testing.T) {
	usdcMint, err := common.NewAccountFromPublicKeyString(usdc.Mint)
	require.NoError(t, err)
	require.False(t, common.IsCoreMint(usdcMint))
	launchpadMint, err := common.NewRandomAccount()
	require.NoError(t, err)

	assert.Equal(t, MaxCoreMintQuarks, GetMaxQuarks(common.CoreMintAccount))
	assert.Equal(t, MaxCoreMintQuarks, GetMaxQuarks(usdcMint))
	assert.Equal(t, uint64(currencycreator.DefaultMintMaxQuarkSupply), GetMaxQuarks(launchpadMint))
}
