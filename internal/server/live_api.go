package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txsearch"
)

// Live JSON requests share the same per-client budget as their HTML equivalents.
func (s *Server) registerLiveAPI(mux *http.ServeMux) {
	register := func(pattern string, h http.HandlerFunc) {
		limit := s.searchRateLimiter.rateLimitMiddleware(h)
		mux.HandleFunc("GET "+pattern, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			limit(w, r)
		})
	}
	register("/api/search", s.handleAPISearch)
	register("/api/tx-state", s.handleAPITxState)
	register("/api/mempool", s.handleAPIMempool)
	register("/api/mempool/history", s.handleAPIMempoolHistory)
}

const liveTimeout = 5 * time.Second

// One identifier per query. Reject malformed escaping and duplicates before
// running any identifier lookup.
func lookupParam(r *http.Request, key string) (string, bool) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	return strings.TrimSpace(q.Get(key)), err == nil && len(q[key]) == 1
}

type searchView struct {
	coverageView
	IndexUnavailable                   bool
	PaymentStart                       *uint64
	TxStateURL                         string
	Query                              string
	Searched, Unavailable, IndexedOnly bool
	Result                             txsearch.Result
	CanLink, SpendLink                 bool
	BlockConflict, SpendConflict       bool
	Observed                           time.Time
	Error                              string
}

func ambiguousSearch(err error) bool {
	return errors.Is(err, txsearch.ErrAmbiguous) || errors.Is(err, pgx.ErrTooManyRows)
}

func (s *Server) search(w http.ResponseWriter, r *http.Request) (searchView, int) {
	q, single := lookupParam(r, "q")
	data := searchView{Query: q, Searched: true}
	switch {
	case !single || !txsearch.ValidQuery(q):
		data.Error = "Enter a 64 or 128 character hexadecimal value."
		return data, http.StatusBadRequest
	case s.Search == nil || s.Search.DB == nil && s.Search.Node == nil:
		data.Unavailable = true
		data.Error = "Search unavailable."
		return data, http.StatusServiceUnavailable
	}
	data.IndexedOnly = s.Search.Node == nil
	// A mined-block miss says nothing about a pending transaction. Offer a
	// separate live state check without issuing that RPC during search.
	if !data.IndexedOnly && txsearch.ValidSignature(q) {
		data.TxStateURL = "/tx-state?excess_sig=" + url.QueryEscape(q)
	}
	ctx, cancel := context.WithTimeout(r.Context(), liveTimeout)
	defer cancel()
	err := s.resolveSearch(ctx, &data)
	if s.DB != nil {
		if data.IndexUnavailable && !data.Index.Quarantined {
			w.Header().Set("X-Index-Status", "unavailable")
		} else {
			setCoverage(w, data.Index)
			data.coverageView = responseCoverage(w, data.Index)
		}
	}
	result := data.Result
	data.Observed = time.Now().UTC()
	switch {
	case ambiguousSearch(err):
		data.Error = "Multiple results found. Use a more specific identifier."
		return data, http.StatusConflict
	case err != nil:
		data.Error = "Search incomplete. A lookup failed. Please try again later."
		return data, http.StatusServiceUnavailable
	}
	if !result.Found {
		return data, http.StatusOK
	}

	// A matching indexed scalar can also supply the full signature.
	if k := result.Kernel; !data.IndexedOnly && data.TxStateURL == "" && k != nil && len(k.ExcessSigNonce) == 32 && len(k.ExcessSigSignature) == 32 {
		data.TxStateURL = fmt.Sprintf("/tx-state?excess_sig=%x%x", k.ExcessSigNonce, k.ExcessSigSignature)
	}

	return data, http.StatusOK
}

// A failed lookup may take a whole RPC timeout. Let other requests use
// the connection during that interval. Check for a new fork or a freshly
// indexed result before publishing any live links.
func (s *Server) resolveSearch(ctx context.Context, data *searchView) error {
	indexed := txsearch.New(s.Search.DB, nil)
	read := func(ctx context.Context, st db.ChainState) error {
		if s.DB != nil {
			start, err := s.DB.PaymentStart(ctx, st)
			if err != nil {
				return err
			}
			data.PaymentStart = start
		}
		hit, err := indexed.Search(ctx, data.Query)
		if err != nil {
			return err
		}
		if hit.Found && s.DB != nil {
			if err := s.DB.CheckBlockSpan(ctx, st, hit.BlockHeight, hit.BlockHeight); err != nil {
				return err
			}
			if ref := hit.PaymentReference; ref.GetIsSpent() {
				if err := s.DB.CheckBlockSpan(ctx, st, ref.SpentHeight, ref.SpentHeight); err != nil {
					return err
				}
				data.SpendLink = true
			}
		}
		data.Result = hit
		return nil
	}
	st, err := s.loadIndex(ctx, read)
	data.Index = st
	if err != nil {
		data.IndexUnavailable = s.DB != nil && !ambiguousSearch(err)
		return err
	}
	if data.Result.Found {
		data.CanLink = true
		return nil
	}
	if s.Search.Node == nil {
		return nil
	}
	live, err := txsearch.New(nil, s.Search.Node).Search(ctx, data.Query)
	if err != nil {
		return err
	}
	data.Result = live
	if s.DB == nil {
		return nil
	}
	data.Index, err = s.loadIndex(ctx, func(ctx context.Context, current db.ChainState) error {
		if !current.SameCheckpoint(st) {
			if err := read(ctx, current); err != nil {
				return err
			}
			if data.Result.Found {
				data.CanLink = true
				return nil
			}
			data.Result = live
		}
		if !live.Found {
			return nil
		}
		// Distinguish an unseen height from a conflicting live branch.
		// A missing row inside the declared interval is an index failure.
		ref := live.PaymentReference
		local := func(height uint64, hash string, timestamp uint64) (match, conflict bool, err error) {
			if !current.Initialized || height < current.Start || height > current.Height {
				return false, false, nil
			}
			if err := s.DB.CheckBlockSpan(ctx, current, height, height); err != nil {
				return false, false, err
			}
			b, e := s.DB.GetBlock(ctx, height)
			if e != nil {
				return false, false, e
			}
			if b.Hash != hash {
				return false, true, nil
			}
			if timestamp != 0 && b.Timestamp != int64(timestamp) {
				return false, false, db.ErrStaleChain
			}
			return true, false, nil
		}
		var e error
		if data.CanLink, data.BlockConflict, e = local(live.BlockHeight, live.BlockHash, ref.GetMinedTimestamp()); e != nil {
			return e
		}
		if data.CanLink {
			// A live identifier on the same branch must also be present
			// in the local block. Kernels and commitments were looked up
			// above. Only a payment reference needs a second lookup.
			if ref == nil {
				return db.ErrStaleChain
			}
			if err := s.DB.CheckOutputAt(ctx, live.BlockHeight, ref.Commitment); err != nil {
				return err
			}
		}
		if ref.GetIsSpent() {
			data.SpendLink, data.SpendConflict, e = local(ref.GetSpentHeight(), fmt.Sprintf("%x", ref.GetSpentBlockHash()), ref.GetSpentTimestamp())
		}
		return e
	})
	if err != nil {
		data.IndexUnavailable = !ambiguousSearch(err)
		data.Result = txsearch.Result{}
	}
	return err
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	data, _ := s.search(w, r)
	if data.IndexUnavailable {
		unavailable(w, r)
		return
	}
	if data.Query == "" {
		data = searchView{}
	}
	if err := s.searchTmpl.Execute(w, data); err != nil {
		log.Printf("server: render search: %v", err)
	}
}

type apiSearchResult struct {
	TxStateURL       string               `json:"tx_state_url,omitempty"`
	Query            string               `json:"query"`
	Found            bool                 `json:"found"`
	IndexedOnly      bool                 `json:"indexed_only"`
	Partial          bool                 `json:"partial"`
	ObservedAt       time.Time            `json:"observed_at"`
	IndexStatus      string               `json:"index_status"`
	IndexVerifiedAt  *time.Time           `json:"index_verified_at,omitempty"`
	PaymentStart     *uint64              `json:"payment_index_start,string,omitempty"`
	Kind             txsearch.Kind        `json:"kind,omitempty"`
	Source           txsearch.Source      `json:"source,omitempty"`
	BlockHeight      *uint64              `json:"block_height,omitempty"`
	BlockHeightExact *uint64              `json:"block_height_exact,string,omitempty"`
	BlockHash        string               `json:"block_hash,omitempty"`
	BlockURL         string               `json:"block_url,omitempty"`
	BlockConflict    bool                 `json:"block_conflict,omitempty"`
	Kernel           *apiKernel           `json:"kernel,omitempty"`
	Output           *apiOutput           `json:"output,omitempty"`
	PaymentReference *apiPaymentReference `json:"payment_reference,omitempty"`
}

// Spend fields are optional. A creation must match the queried reference.
type apiPaymentReference struct {
	Commitment           string  `json:"commitment,omitempty"`
	OutputHash           string  `json:"output_hash,omitempty"`
	MinValuePromise      *uint64 `json:"min_value_promise,omitempty"`
	MinValuePromiseExact *uint64 `json:"min_value_promise_exact,string,omitempty"`
	MinedTimestamp       uint64  `json:"mined_timestamp,omitempty"`
	MinedTimestampExact  uint64  `json:"mined_timestamp_exact,string,omitempty"`
	IsSpent              *bool   `json:"is_spent,omitempty"`
	SpendStatus          string  `json:"spend_status"`
	SpentHeight          *uint64 `json:"spent_height,omitempty"`
	SpentHeightExact     *uint64 `json:"spent_height_exact,string,omitempty"`
	SpentBlockHash       string  `json:"spent_block_hash,omitempty"`
	SpentBlockURL        string  `json:"spent_block_url,omitempty"`
	SpentBlockConflict   bool    `json:"spent_block_conflict,omitempty"`
	SpentTimestamp       uint64  `json:"spent_timestamp,omitempty"`
	SpentTimestampExact  uint64  `json:"spent_timestamp_exact,string,omitempty"`
}

func (s *Server) handleAPISearch(w http.ResponseWriter, r *http.Request) {
	data, code := s.search(w, r)
	if code != http.StatusOK {
		writeJSONError(w, code, data.Error)
		return
	}
	hit, st := data.Result, data.Index
	out := apiSearchResult{
		Query: data.Query, Found: hit.Found, IndexedOnly: data.IndexedOnly, Partial: hit.Partial,
		ObservedAt: data.Observed, IndexStatus: data.IndexStatus, IndexVerifiedAt: st.VerifiedAt, PaymentStart: data.PaymentStart,
		Kind: hit.Kind, Source: hit.Source, BlockHash: hit.BlockHash, BlockConflict: data.BlockConflict,
	}
	if out.IndexStatus == "" {
		out.IndexStatus = indexStatus(st)
	}
	if data.TxStateURL != "" {
		out.TxStateURL = "/api" + data.TxStateURL
	}
	if hit.Found {
		out.BlockHeight = &hit.BlockHeight
		out.BlockHeightExact = out.BlockHeight
	}
	if data.CanLink {
		out.BlockURL = fmt.Sprintf("/api/blocks/%d", hit.BlockHeight)
	}
	if k := hit.Kernel; k != nil {
		out.Kernel = &apiKernel{*k, k.Fee, k.LockHeight}
	}
	if o := hit.Output; o != nil {
		out.Output = &apiOutput{Output: *o, MaturityExact: o.Maturity, InstanceSuffix: coinbaseSuffix(*o)}
	}
	if ref := hit.PaymentReference; ref != nil {
		p := &apiPaymentReference{SpendStatus: hit.SpendStatus, OutputHash: fmt.Sprintf("%x", ref.GetOutputHash())}
		if hit.Source == txsearch.SourceLive || ref.IsSpent {
			p.IsSpent = &ref.IsSpent
		}
		p.Commitment = fmt.Sprintf("%x", ref.GetCommitment())
		p.MinedTimestamp = ref.GetMinedTimestamp()
		p.MinedTimestampExact = p.MinedTimestamp
		p.MinValuePromise = &ref.MinValuePromise
		p.MinValuePromiseExact = p.MinValuePromise
		if ref.IsSpent {
			p.SpentTimestamp = ref.GetSpentTimestamp()
			p.SpentTimestampExact = p.SpentTimestamp
			p.SpentBlockHash = fmt.Sprintf("%x", ref.GetSpentBlockHash())
			p.SpentHeight = &ref.SpentHeight
			p.SpentHeightExact = p.SpentHeight
			p.SpentBlockConflict = data.SpendConflict
			if data.SpendLink {
				p.SpentBlockURL = fmt.Sprintf("/api/blocks/%d", ref.GetSpentHeight())
			}
		}
		out.PaymentReference = p
	}
	writeJSON(w, code, out)
}

type txStateView struct {
	ExcessSig            string
	Checked, Unavailable bool
	Result               txsearch.TransactionStateResult
	Observed             time.Time
	Error                string
}

func (s *Server) txState(r *http.Request) (txStateView, int) {
	q, single := lookupParam(r, "excess_sig")
	data := txStateView{ExcessSig: q, Checked: true}
	switch {
	case !single || !txsearch.ValidSignature(q):
		data.Error = "Enter the full 128 character hexadecimal signature."
		return data, http.StatusBadRequest
	case s.Search == nil || s.Search.Node == nil:
		data.Unavailable = true
		data.Error = "Live status unavailable."
		return data, http.StatusServiceUnavailable
	}
	ctx, cancel := context.WithTimeout(r.Context(), liveTimeout)
	defer cancel()
	result, err := s.Search.CheckTransactionState(ctx, q)
	if err != nil {
		data.Error = "Transaction state unavailable. Please try again later."
		return data, http.StatusServiceUnavailable
	}
	data.Result = result
	data.Observed = time.Now().UTC()
	return data, http.StatusOK
}

func (s *Server) handleTxState(w http.ResponseWriter, r *http.Request) {
	data, _ := s.txState(r)
	if data.ExcessSig == "" {
		data = txStateView{}
	}
	if err := s.txStateTmpl.Execute(w, data); err != nil {
		log.Printf("server: render tx-state: %v", err)
	}
}

type apiTxState struct {
	ExcessSig  string    `json:"excess_sig"`
	State      string    `json:"state"`
	ObservedAt time.Time `json:"observed_at"`
}

func (s *Server) handleAPITxState(w http.ResponseWriter, r *http.Request) {
	data, code := s.txState(r)
	if code != http.StatusOK {
		writeJSONError(w, code, data.Error)
		return
	}
	writeJSON(w, code, apiTxState{data.ExcessSig, data.Result.State, data.Observed})
}
