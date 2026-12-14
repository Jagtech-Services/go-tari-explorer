package server

import (
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// Keep the published numeric properties for existing clients. Decimal strings
// let binary64 clients use BigInt without first rounding the JSON number.
type apiBlock struct {
	db.Block
	NonceExact      uint64  `json:"nonce_exact,string"`
	DifficultyExact uint64  `json:"difficulty_exact,string"`
	AdjustedExact   *uint64 `json:"adjusted_difficulty_exact,string"`
	AchievedExact   *uint64 `json:"achieved_difficulty_exact,string"`
	RewardExact     uint64  `json:"reward_micro_minotari_exact,string"`
	RewardKnown     bool    `json:"reward_known"`
}

func exactBlock(b db.Block) apiBlock {
	return apiBlock{Block: b, NonceExact: b.Nonce, DifficultyExact: b.Difficulty, AdjustedExact: b.AdjustedDifficulty, AchievedExact: b.AchievedDifficulty, RewardExact: b.RewardMicroMinotari, RewardKnown: b.RewardMicroMinotari != 0}
}

type apiKernel struct {
	db.Kernel
	FeeExact        uint64 `json:"fee_exact,string"`
	LockHeightExact uint64 `json:"lock_height_exact,string"`
}
type apiOutput struct {
	db.Output
	MaturityExact  uint64 `json:"maturity_exact,string"`
	InstanceSuffix string `json:"instance_suffix,omitempty"`
}
type apiRewardAlgo struct {
	db.RewardBucketRow
	RXMExact   uint64 `json:"rxm_exact,string"`
	RXTExact   uint64 `json:"rxt_exact,string"`
	C29Exact   uint64 `json:"c29_exact,string"`
	SHA3XExact uint64 `json:"sha3x_exact,string"`
}
type apiRewardPool struct {
	db.RewardPoolBucketRow
	RewardExact uint64 `json:"reward_exact,string"`
}

func project[T, U any](rows []T, f func(T) U) []U {
	out := make([]U, len(rows))
	for i, row := range rows {
		out[i] = f(row)
	}
	return out
}
