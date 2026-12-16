package swap

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRecordSwapTotalLimit(t *testing.T) {
	record := Record{
		SwapId:               "swap",
		Kind:                 KindReserve,
		Owner:                "owner",
		FromMint:             "source",
		ToMint:               "destination",
		FundingId:            "funding",
		FundingSource:        FundingSourceSubmitIntent,
		Nonce:                "nonce",
		Blockhash:            "blockhash",
		ProofSignature:       "proof",
		TransactionSignature: "signature",
		State:                StateCreated,
	}

	record.SwapAmount = math.MaxInt64
	require.NoError(t, record.Validate())
	record.FeeAmount = 1
	require.Error(t, record.Validate())
	record.SwapAmount = math.MaxInt64 - 1
	require.NoError(t, record.Validate())

	record.SwapAmount = math.MaxUint64
	require.Error(t, record.Validate())
	record.SwapAmount = 1
	record.FeeAmount = math.MaxUint64
	require.Error(t, record.Validate())
}
