package swap

import (
	"errors"
	"math"
	"time"
)

type State uint8

const (
	StateUnknown State = iota
	StateCreated
	StateFunding
	StateFunded
	StateSubmitting
	StateFinalized
	StateFailed
	StateCancelling
	StateCancelled
)

type FundingSource uint8

const (
	FundingSourceUnknown = iota
	FundingSourceSubmitIntent
	FundingSourceExternalWallet
	FundingSourceCoinbaseOnramp
)

type Kind uint8

const (
	KindUnknown Kind = iota
	KindReserve
	KindStablecoin
)

type Record struct {
	Id uint64

	SwapId string

	Kind Kind

	Owner            string
	DestinationOwner string

	FromMint   string
	ToMint     string
	SwapAmount uint64
	FeeAmount  uint64

	FundingId     string
	FundingSource FundingSource

	Nonce     string
	Blockhash string

	ProofSignature string

	TransactionSignature string
	TransactionBlob      []byte

	State State

	Version uint64

	CreatedAt time.Time
}

func (r *Record) Clone() Record {
	return Record{
		Id: r.Id,

		SwapId: r.SwapId,

		Kind: r.Kind,

		Owner:            r.Owner,
		DestinationOwner: r.DestinationOwner,

		FromMint:   r.FromMint,
		ToMint:     r.ToMint,
		SwapAmount: r.SwapAmount,
		FeeAmount:  r.FeeAmount,

		FundingId:     r.FundingId,
		FundingSource: r.FundingSource,

		Nonce:     r.Nonce,
		Blockhash: r.Blockhash,

		ProofSignature: r.ProofSignature,

		TransactionSignature: r.TransactionSignature,
		TransactionBlob:      r.TransactionBlob,

		State: r.State,

		Version: r.Version,

		CreatedAt: r.CreatedAt,
	}
}

func (r *Record) CopyTo(dst *Record) {
	dst.Id = r.Id

	dst.SwapId = r.SwapId

	dst.Kind = r.Kind

	dst.Owner = r.Owner
	dst.DestinationOwner = r.DestinationOwner

	dst.FromMint = r.FromMint
	dst.ToMint = r.ToMint
	dst.SwapAmount = r.SwapAmount
	dst.FeeAmount = r.FeeAmount

	dst.FundingId = r.FundingId
	dst.FundingSource = r.FundingSource

	dst.Nonce = r.Nonce
	dst.Blockhash = r.Blockhash

	dst.ProofSignature = r.ProofSignature

	dst.TransactionSignature = r.TransactionSignature
	dst.TransactionBlob = r.TransactionBlob

	dst.State = r.State

	dst.Version = r.Version

	dst.CreatedAt = r.CreatedAt
}

// CheckedTotal returns the funding amount including fees if it fits within limit.
func CheckedTotal(amount, fee, limit uint64) (uint64, bool) {
	if amount > limit || fee > limit-amount {
		return 0, false
	}
	return amount + fee, true
}

func (r *Record) Validate() error {
	if len(r.SwapId) == 0 {
		return errors.New("swap id is requried")
	}

	if r.Kind == KindUnknown {
		return errors.New("kind is required")
	}

	if len(r.Owner) == 0 {
		return errors.New("owner is required")
	}

	if r.Kind == KindStablecoin && len(r.DestinationOwner) == 0 {
		return errors.New("destination owner is required for stablecoin swaps")
	}

	if len(r.FromMint) == 0 {
		return errors.New("source mint is required")
	}

	if len(r.ToMint) == 0 {
		return errors.New("destination mint is required")
	}

	if r.SwapAmount == 0 {
		return errors.New("swap amount is required")
	}

	// History stores the combined quantity in a signed BIGINT.
	if _, ok := CheckedTotal(r.SwapAmount, r.FeeAmount, math.MaxInt64); !ok {
		return errors.New("swap amount plus fee exceeds int64 range")
	}

	if len(r.FundingId) == 0 {
		return errors.New("funding id is required")
	}

	if r.FundingSource == FundingSourceUnknown {
		return errors.New("funding source is required")
	}

	if len(r.Nonce) == 0 {
		return errors.New("nonce is required")
	}

	if len(r.Blockhash) == 0 {
		return errors.New("blockhash is required")
	}

	if len(r.ProofSignature) == 0 {
		return errors.New("proof signature is required")
	}

	if len(r.TransactionSignature) == 0 {
		return errors.New("transaction signature is empty")
	}

	return nil
}

func (s State) String() string {
	switch s {
	case StateCreated:
		return "created"
	case StateFunding:
		return "funding"
	case StateFunded:
		return "funded"
	case StateSubmitting:
		return "submitting"
	case StateFinalized:
		return "finalized"
	case StateFailed:
		return "failed"
	case StateCancelling:
		return "cancelling"
	case StateCancelled:
		return "cancelled"
	}
	return "unknown"
}

func (k Kind) String() string {
	switch k {
	case KindReserve:
		return "reserve"
	case KindStablecoin:
		return "stablecoin"
	}
	return "unknown"
}
