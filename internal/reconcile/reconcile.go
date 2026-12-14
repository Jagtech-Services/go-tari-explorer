// Package reconcile compares a frozen explorer checkpoint with one explicitly
// selected archival node. It neither migrates nor modifies the database.
package reconcile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

const MaxBatch = 20

type Options struct {
	HeaderWitness                                       string
	Archive                                             string
	Network                                             uint32
	Genesis                                             string
	Independent, AllowSameSource, AllowUnsyncedLocalNet bool
	Full, Prefetch, SplitOnTimeout                      bool
	From, To, BatchSize                                 uint64
	BatchInterval, ArchiveTimeout                       time.Duration
}

func endpoint(address string) (string, error) {
	host, port, err := net.SplitHostPort(address)
	p, e := strconv.ParseUint(port, 10, 16)
	if err != nil || e != nil || p == 0 || host == "" || strings.ContainsAny(host, " /@,?#%\t\r\n") {
		return "", errors.New("expected one archive host:port")
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	}
	if host == "" {
		return "", errors.New("empty archive host")
	}
	return net.JoinHostPort(host, strconv.FormatUint(p, 10)), nil
}

// Validate must run before dialing either service. A distinct endpoint is
// necessary but insufficient proof of an independently operated data source.
func (o Options) Validate(indexHosts []string) error {
	archive, err := endpoint(o.Archive)
	if err != nil {
		return err
	}
	if err := o.validateWitness(archive); err != nil {
		return err
	}
	if o.Independent == o.AllowSameSource {
		return errors.New("choose -independent or -allow-same-source")
	}
	if o.Independent {
		for _, s := range indexHosts {
			index, err := endpoint(s)
			if err != nil {
				return errors.New("invalid configured indexing endpoint")
			}
			if archive == index {
				return errors.New("archive is a configured indexing source")
			}
		}
	}
	if o.Network != 0 && o.Network != 16 && o.Network != 38 {
		return errors.New("unsupported network")
	}
	if o.AllowUnsyncedLocalNet && o.Network != 16 {
		return errors.New("unsynced exemption requires LocalNet")
	}
	if _, err := nodeclient.ParseIdentity(strconv.FormatUint(uint64(o.Network), 10), o.Genesis); err != nil {
		return err
	}
	if o.BatchSize == 0 || o.BatchSize > MaxBatch {
		return errors.New("invalid batch size")
	}
	if o.ArchiveTimeout < 0 || o.ArchiveTimeout > nodeclient.MaxArchiveTimeout {
		return errors.New("invalid archive timeout")
	}
	if o.BatchInterval < 0 {
		return errors.New("negative batch interval")
	}
	if o.Prefetch && o.BatchInterval != 0 {
		return errors.New("-prefetch requires a zero -batch-interval")
	}
	if o.Full && (o.From != 0 || o.To != 0) || o.From > o.To || o.To >= math.MaxInt64 {
		return errors.New("invalid requested interval")
	}
	return nil
}

func (o Options) interval(s db.ChainState) (uint64, uint64, error) {
	if len(s.GenesisHash) != 64 || o.Network != 16 && o.Genesis == "" || o.Genesis != "" && !strings.EqualFold(o.Genesis, s.GenesisHash) {
		return 0, 0, errors.New("database genesis conflicts with network or trusted hash")
	}
	if (s.VerifiedAt == nil) != (s.Work == "") {
		return 0, 0, errors.New("inconsistent checkpoint provenance")
	}
	if t := s.VerifiedAt; t != nil {
		g, public := publicGenesis(o.Network)
		if t.Unix() < 0 || t.After(time.Now()) || public && uint64(t.Unix()) < g.timestamp {
			return 0, 0, errors.New("invalid checkpoint verification time")
		}
	}
	if o.Full {
		if s.Start != 0 || s.Work == "" {
			return 0, 0, errors.New("full comparison requires genesis through a verified checkpoint")
		}
		return 0, s.Height, nil
	}
	if o.From < s.Start || o.To > s.Height {
		return 0, 0, errors.New("requested interval outside indexed coverage")
	}
	return o.From, o.To, nil
}

type chainLink struct {
	hash    string
	kernels uint64
}

func (m *manifest) headerAt(ctx context.Context, p *nodeclient.Candidate, h uint64, verifiedAt *time.Time) (chainLink, error) {
	link, _, err := m.headerRun(ctx, p, h, h, verifiedAt)
	return link, err
}

// For bounded scans, check the parent kernel MMR size and seed any active
// backoff from consecutive headers cryptographically linked to the range.
func (m *manifest) headerRun(ctx context.Context, p *nodeclient.Candidate, first, last uint64, verifiedAt *time.Time) (chainLink, algoRun, error) {
	rows, err := retryArchive(ctx, m, func() ([]*tg.BlockHeaderResponse, error) {
		return p.ListHeaders(ctx, first, last)
	})
	if err != nil {
		return chainLink{}, algoRun{}, fmt.Errorf("archive headers unavailable [%d,%d]", first, last)
	}
	var run algoRun
	for _, row := range rows {
		h := row.Header
		_, hash, err := headerHashes(p.Network, h)
		if err != nil || !bytes.Equal(hash[:], h.Hash) {
			return chainLink{}, algoRun{}, fmt.Errorf("invalid archive header at %d", h.Height)
		}
		if err := checkTimestamp(p.Network, h, verifiedAt); err != nil {
			return chainLink{}, algoRun{}, fmt.Errorf("height %d: %w", h.Height, err)
		}
		run.push(h.Pow.PowAlgo)
	}
	tip := rows[len(rows)-1].Header
	return chainLink{hex.EncodeToString(tip.Hash), tip.KernelMmrSize}, run, nil
}

func (m *manifest) probe(ctx context.Context, c *nodeclient.Client, s db.ChainState, from uint64) (*nodeclient.Candidate, error) {
	peers, err := retryArchive(ctx, m, func() ([]*nodeclient.Candidate, error) {
		return c.Candidates(ctx, s.GenesisHash)
	})
	if err != nil || len(peers) != 1 {
		return nil, errors.New("archive unavailable, unsynchronized or failed identity checks")
	}
	peer := peers[0]
	h := peer.Tip.Metadata.BestBlockHeight
	if peer.Tip.Metadata.PrunedHeight > from {
		return nil, errors.New("archive omits requested historical bodies")
	}
	if h < s.Height {
		return nil, errors.New("archive behind database checkpoint")
	}
	if !strings.HasPrefix(peer.Version, "6.") {
		return nil, errors.New("unsupported archive version, expected Tari v6")
	}
	anchor, err := m.headerAt(ctx, peer, s.Height, s.VerifiedAt)
	if err != nil {
		return nil, err
	}
	if anchor.hash != s.Hash {
		return nil, errors.New("archive and database checkpoint hashes disagree")
	}
	if bound := s.WorkAnchor(); bound.Work != "" {
		info := peerInfo(peer)
		candidate := db.WorkAnchor{Height: info.Tip, Hash: info.Hash, Work: info.Work}
		cmp, err := candidate.Compare(bound)
		// A heavier branch above the frozen interval may supersede the
		// pending head. Its work must still clear the durable lower bound.
		if err != nil || cmp < 0 {
			return nil, errors.New("inconsistent cumulative work")
		}
	}
	return peer, nil
}

// Compare performs a single bounded-memory pass. Only safe descriptions
// reach the manifest. Do not pass remote messages or DSN-bearing errors to it.
func Compare(ctx context.Context, d *db.DB, o Options, indexHosts []string, out io.Writer) error {
	if spec, ok := publicGenesis(o.Network); ok {
		if o.Genesis != "" && !strings.EqualFold(o.Genesis, spec.hash) {
			return errors.New("trusted genesis conflicts with public network")
		}
		o.Genesis = spec.hash
	}
	return comparePinned(ctx, d, o, indexHosts, out)
}

// comparePinned takes the already resolved network identity. Every probe,
// page and checkpoint must agree with the same genesis.
func comparePinned(ctx context.Context, d *db.DB, o Options, indexHosts []string, out io.Writer) error {
	if err := o.Validate(indexHosts); err != nil {
		return err
	}
	archive, _ := endpoint(o.Archive)
	client, err := nodeclient.New([]string{"passthrough:///" + archive})
	if err != nil {
		return errors.New("archive client initialization failed")
	}
	defer client.Close()
	if o.ArchiveTimeout == 0 {
		o.ArchiveTimeout = nodeclient.DefaultArchiveTimeout
	}
	client.ArchiveTimeout = o.ArchiveTimeout
	client.ExpectedNetwork = &o.Network
	client.AllowUnsyncedLocalNet = o.AllowUnsyncedLocalNet
	m := newManifest(out)
	m.interval = o.BatchInterval
	err = m.scan(ctx, d, client, o)
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	qualified := o.Full && o.Independent && o.Network != 16 && m.archive.Blocks > 1 &&
		m.rawTargets == m.archive.Blocks-1 && m.verifiedWork != "" &&
		m.proofs.KernelRoots == m.archive.Blocks && m.proofs.BodyRoots == m.archive.Blocks
	if e := m.finish(err, qualified); e != nil {
		return errors.New("manifest write failed")
	}
	if err != nil {
		return err
	}
	if m.differences > 0 {
		return errors.New("index differs from archive")
	}
	return nil
}

func (m *manifest) scan(ctx context.Context, d *db.DB, c *nodeclient.Client, o Options) error {
	s, err := d.ReconciliationCheckpoint(ctx)
	if err != nil {
		return errors.New("invalid schema, database coverage or checkpoint")
	}
	from, to, err := o.interval(s)
	if err != nil {
		return err
	}
	peer, err := m.probe(ctx, c, s, from)
	if err != nil {
		return err
	}
	start := peerInfo(peer)
	archive, _ := endpoint(o.Archive)
	var pending *db.WorkAnchor
	if s.Pending.Work != "" {
		pending = &s.Pending
	}
	if err := m.out.Encode(map[string]any{
		"pending_head": pending,
		"type":         "start", "format": "tari-reconcile-v1", "started_at": time.Now().UTC(), "archive_endpoint_sha256": fmt.Sprintf("%x", sha256.Sum256([]byte(archive))),
		"network": o.Network, "archive": start, "checkpoint": s, "lag_at_start": start.Tip - s.Height, "from": from, "to": to, "batch_size": o.BatchSize, "full": o.Full,
		"batch_interval": m.interval.String(), "prefetch": o.Prefetch, "archive_timeout": o.ArchiveTimeout.String(), "max_retries_per_read": maxRetries,
		"split_on_timeout": o.SplitOnTimeout, "max_split_depth": maxSplitDepth,
		"independent_declared": o.Independent, "same_source_diagnostic": o.AllowSameSource, "allow_unsynced_localnet": o.AllowUnsyncedLocalNet,
	}); err != nil {
		return errors.New("manifest write failed")
	}
	var previous chainLink
	var run algoRun
	if from > 0 {
		lookback := uint64(1)
		if o.Network == 38 && backoffCap(o.Network, to) > 1 {
			lookback = min(maxLookback, from)
		}
		previous, run, err = m.headerRun(ctx, peer, from-lookback, from-1, s.VerifiedAt)
		if err != nil {
			return err
		}
	}
	last, err := m.headerAt(ctx, peer, to, s.VerifiedAt)
	if err != nil {
		return err
	}
	reader := pageReader{archive: peer, splitOnTimeout: o.SplitOnTimeout, interval: o.BatchInterval}
	if o.HeaderWitness != "" {
		if err := m.startWitness(ctx, o, s, to, last); err != nil {
			return err
		}
		defer m.witness.client.Close()
		reader.witness = m.witness.peer
	}
	parent := previous
	e := newEmission(o.Network)
	domains := txhash.New(o.Network)
	var kernels *txhash.Peaks
	if from == 0 {
		kernels = new(txhash.Peaks)
	}
	var sums targetSums
	var replay *lwmaReplay
	switch {
	case to == 0:
		m.rawMode = "genesis_only"
	case o.Network == 16:
		m.rawMode = "localnet_constant"
	case from > 0:
		m.rawMode = "archive_only_missing_genesis"
	default:
		m.rawMode = "independent_lwma"
		replay = &lwmaReplay{network: o.Network}
	}
	for page := range readPages(ctx, from, to, o, reader.fetch) {
		m.retries += page.retries
		m.splits += page.splits
		if m.witness != nil {
			m.witness.rpc.retries += page.witnessRetries
		}
		if page.err != nil {
			return page.err
		}
		lo, hi := page.lo, page.hi
		local, err := d.ReconciliationBatch(ctx, s, lo, hi)
		if errors.Is(err, db.ErrStaleChain) {
			return errors.New("database checkpoint changed during comparison")
		}
		if err != nil {
			return fmt.Errorf("database range failed [%d,%d]", lo, hi)
		}
		before := m.differences
		for i, v := range page.blocks {
			height := lo + uint64(i)
			subsidy, err := e.at(ctx, height)
			if err != nil {
				return err
			}
			ref, err := reference(o.Network, v, subsidy, previous.kernels, s.VerifiedAt)
			if err != nil {
				return fmt.Errorf("height %d: %w", height, err)
			}
			if ref.Block.Height != height || height > 0 && ref.Block.PrevHash != previous.hash || height == 0 && ref.Block.Hash != s.GenesisHash {
				return fmt.Errorf("disconnected archive at %d", height)
			}
			if o.Network != 16 {
				if err := m.proofs.verify(domains, v.Block, kernels); err != nil {
					return fmt.Errorf("height %d: %w", height, err)
				}
			}
			if replay != nil {
				base, adjusted, err := replay.predict(height, v.Block.Header.Timestamp, ref.Block.PowAlgoRaw)
				if err != nil {
					return fmt.Errorf("height %d: %w", height, err)
				}
				if base != ref.Block.Difficulty {
					return fmt.Errorf("height %d: independent LWMA raw target mismatch (expected %d, observed %d)", height, base, ref.Block.Difficulty)
				}
				sums.add(ref.Block.PowAlgoRaw, base)
				if height > 0 && adjusted != *ref.Block.AdjustedDifficulty {
					return fmt.Errorf("height %d: adjusted target mismatch", height)
				}
			} else if height > 0 {
				adjusted, err := run.adjusted(o.Network, height, ref.Block.PowAlgoRaw, ref.Block.Difficulty)
				if err != nil {
					return fmt.Errorf("height %d: %w", height, err)
				}
				if adjusted != *ref.Block.AdjustedDifficulty {
					return fmt.Errorf("height %d: adjusted target mismatch", height)
				}
				run.push(ref.Block.PowAlgoRaw)
			}
			if m.witness != nil {
				if err := m.witness.compare(ctx, height, v, page.witness[i]); err != nil {
					return err
				}
			}
			if err := m.compare(height, local[height], ref); err != nil {
				return errors.New("manifest write failed")
			}
			if replay != nil && height > 0 {
				m.rawTargets++
			}
			previous = chainLink{ref.Block.Hash, ref.Block.KernelMmrSize}
		}
		batch := map[string]any{
			"type": "batch", "from": lo, "to": hi, "archive_last_hash": previous.hash, "different_heights": m.differences - before, "retries": page.retries, "archive_splits": page.splits,
			"index_running_sha256": m.index.summary().Digest, "archive_running_sha256": m.archive.summary().Digest,
		}
		if w := m.witness; w != nil {
			batch["header_witness_running_sha256"] = hex.EncodeToString(w.witness.Sum(nil))
			batch["header_witness_pruned_differences"] = w.report.PrunedDifferences
		}
		if err := m.out.Encode(batch); err != nil {
			return errors.New("manifest write failed")
		}
	}
	// A pending head above the frozen interval is only a lower bound for
	// selecting peers. Never compare its work with the shorter local prefix.
	if from == 0 && to == s.Height && s.Work != "" && o.Network != 16 {
		expected := s.WorkAnchor()
		expected.Work = sums.work(o.Network, to)
		if cmp, err := expected.Compare(s.WorkAnchor()); err != nil || cmp != 0 {
			return errors.New("independent cumulative work mismatch")
		}
		m.verifiedWork = expected.Work
	}
	// Surface only our own comparison errors, never raw driver errors
	// from transaction startup or completion.
	var failure error
	err = d.ReadSnapshot(ctx, func(ctx context.Context) error {
		failure = m.verifySnapshot(ctx, d, s, from, to, o.BatchSize, parent.hash, last.hash)
		return failure
	})
	if failure != nil {
		return failure
	}
	if err != nil {
		return errors.New("database snapshot replay failed")
	}
	// A peer may extend normally during a long scan. Re-observe both pinned
	// endpoints and the original head so a fork or rollback cannot pass.
	end, err := m.probe(ctx, c, s, from)
	if err != nil {
		return err
	}
	oldHead, err := m.headerAt(ctx, end, start.Tip, nil)
	if err != nil {
		return err
	}
	current, err := m.headerAt(ctx, end, to, s.VerifiedAt)
	if err != nil {
		return err
	}
	final := peerInfo(end)
	if previous != last || last != current || oldHead.hash != start.Hash || final.Version != start.Version || final.Tip < start.Tip ||
		final.Tip == start.Tip && final.Work != start.Work || final.Tip > start.Tip && end.Work().Cmp(peer.Work()) <= 0 {
		return errors.New("archive changed during comparison")
	}

	if m.witness != nil {
		if err := m.witness.finish(ctx, s, from, to, last); err != nil {
			return err
		}
	}
	observed, err := d.ReconciliationCheckpoint(ctx)
	if err != nil || !observed.SameCheckpoint(s) {
		return errors.New("database checkpoint changed during comparison")
	}
	if err := m.out.Encode(map[string]any{"type": "end", "archive": final, "checkpoint_revision": observed.Revision}); err != nil {
		return errors.New("manifest write failed")
	}
	return nil
}

// A manual edit or partial restore can bypass chain_state. A second,
// database-only pass proves all the compared rows coexisted in one
// read-only snapshot, without keeping a transaction open during RPCs.
func (m *manifest) verifySnapshot(ctx context.Context, d *db.DB, s db.ChainState, from, to, size uint64, parent, last string) error {
	if from > s.Start {
		b, err := d.GetBlock(ctx, from-1)
		if err != nil || b.Hash != parent {
			return errors.New("left boundary parent mismatch")
		}
	}
	if to < s.Height {
		b, err := d.GetBlock(ctx, to+1)
		if err != nil || b.PrevHash != last {
			return errors.New("right boundary successor mismatch")
		}
	}
	digest := newAccumulator()
	for lo := from; lo <= to; {
		hi := min(to, lo+size-1)
		rows, err := d.ReconciliationBatch(ctx, s, lo, hi)
		if errors.Is(err, db.ErrStaleChain) {
			return errors.New("database checkpoint changed during comparison")
		}
		if err != nil {
			return errors.New("database snapshot replay failed")
		}
		for h := lo; h <= hi; h++ {
			if _, err := digest.add(rows[h]); err != nil {
				return errors.New("database snapshot digest failed")
			}
		}
		lo = hi + 1
	}
	if digest.summary().Digest != m.index.summary().Digest {
		return errors.New("database rows changed during comparison")
	}
	return nil
}
