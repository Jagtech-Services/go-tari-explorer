package server

import (
	"net/http"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

type apiMempoolStats struct {
	UnconfirmedTxs         uint64 `json:"unconfirmed_txs"`
	UnconfirmedTxsExact    uint64 `json:"unconfirmed_txs_exact,string"`
	ReorgTxs               uint64 `json:"reorg_txs"`
	ReorgTxsExact          uint64 `json:"reorg_txs_exact,string"`
	UnconfirmedWeight      uint64 `json:"unconfirmed_weight"`
	UnconfirmedWeightExact uint64 `json:"unconfirmed_weight_exact,string"`
}

type apiPendingTransaction struct {
	ExcessSig   string  `json:"excess_sig,omitempty"`
	Fee         *uint64 `json:"fee_micro_minotari"`
	FeeExact    *uint64 `json:"fee_micro_minotari_exact,string"`
	InputCount  int     `json:"input_count"`
	OutputCount int     `json:"output_count"`
	KernelCount int     `json:"kernel_count"`
}

type apiMempool struct {
	Partial       bool                    `json:"partial"`
	Stats         *apiMempoolStats        `json:"stats,omitempty"`
	StatsObserved *time.Time              `json:"stats_observed_at,omitempty"`
	StatsError    string                  `json:"stats_error,omitempty"`
	Transactions  []apiPendingTransaction `json:"transactions"`
	TxObserved    *time.Time              `json:"transactions_observed_at,omitempty"`
	TxError       string                  `json:"transactions_error,omitempty"`
}

func (s *Server) handleAPIMempool(w http.ResponseWriter, r *http.Request) {
	data := s.mempool(r.Context())
	if data.StatsObserved == nil && data.TxObserved == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "mempool unavailable")
		return
	}
	out := apiMempool{
		Partial:       data.StatsObserved == nil || data.TxObserved == nil,
		StatsObserved: data.StatsObserved, StatsError: data.StatsError,
		TxObserved: data.TxObserved, TxError: data.TxError,
		Transactions: project(data.Txs, func(tx mempoolTxView) apiPendingTransaction {
			return apiPendingTransaction{ExcessSig: tx.ExcessSigHex, Fee: tx.FeeMicroMinotari, FeeExact: tx.FeeMicroMinotari,
				InputCount: tx.InputCount, OutputCount: tx.OutputCount, KernelCount: tx.KernelCount}
		}),
	}
	if v := data.Stats; v != nil {
		out.Stats = &apiMempoolStats{
			UnconfirmedTxs: v.UnconfirmedTxs, UnconfirmedTxsExact: v.UnconfirmedTxs,
			ReorgTxs: v.ReorgTxs, ReorgTxsExact: v.ReorgTxs,
			UnconfirmedWeight: v.UnconfirmedWeight, UnconfirmedWeightExact: v.UnconfirmedWeight,
		}
	}
	writeJSON(w, http.StatusOK, out)
}

type apiSnapshot struct {
	SnapshotTime           time.Time `json:"snapshot_time"`
	UnconfirmedTxs         int32     `json:"unconfirmed_txs"`
	ReorgTxs               int32     `json:"reorg_txs"`
	UnconfirmedWeight      int64     `json:"unconfirmed_weight"`
	UnconfirmedWeightExact int64     `json:"unconfirmed_weight_exact,string"`
}

type apiMempoolHistory struct {
	From      time.Time     `json:"from"`
	To        time.Time     `json:"to"`
	Snapshots []apiSnapshot `json:"snapshots"`
}

func (s *Server) handleAPIMempoolHistory(w http.ResponseWriter, r *http.Request) {
	p, rows, code, err := s.mempoolHistory(r)
	if err != nil {
		writeJSONError(w, code, err.Error())
		return
	}
	writeJSON(w, code, apiMempoolHistory{From: p.From, To: p.To, Snapshots: project(rows, func(row db.MempoolSnapshot) apiSnapshot {
		return apiSnapshot{SnapshotTime: row.SnapshotTime.UTC(), UnconfirmedTxs: row.UnconfirmedTxs, ReorgTxs: row.ReorgTxs,
			UnconfirmedWeight: row.UnconfirmedWeight, UnconfirmedWeightExact: row.UnconfirmedWeight}
	})})
}
