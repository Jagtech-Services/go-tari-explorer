package db

import (
	"encoding/hex"
	"errors"
	"math"
	"math/big"
	"strings"
)

// ErrConflictingWork denotes two different heads reporting the same score,
// or inconsistent height or work for a single header hash.
var ErrConflictingWork = errors.New("db: conflicting cumulative work")

func (a WorkAnchor) score() (*big.Int, error) {
	if a.Hash == "" || a.Height >= math.MaxInt64 || len(a.Work) == 0 || len(a.Work) > 128 {
		return nil, errors.New("db: incomplete work anchor")
	}
	raw, err := hex.DecodeString(a.Work)
	if err != nil {
		return nil, errors.New("db: invalid work encoding")
	}
	value := new(big.Int).SetBytes(raw)
	if a.Height > 0 && value.Sign() == 0 {
		return nil, errors.New("db: missing cumulative work")
	}
	return value, nil
}

// Compare compares cumulative work as unsigned, big-endian bytes. Equal work
// can only refresh the same head. Leading zeroes do not change the score.
func (a WorkAnchor) Compare(previous WorkAnchor) (int, error) {
	current, err := a.score()
	if err != nil {
		return 0, err
	}
	prior, err := previous.score()
	if err != nil {
		return 0, err
	}
	cmp := current.Cmp(prior)
	if a.Hash == previous.Hash {
		if a.Height != previous.Height || cmp != 0 {
			return 0, ErrConflictingWork
		}
	} else if cmp == 0 {
		return 0, ErrConflictingWork
	}
	return cmp, nil
}

// Validate restored data too. Missing or disabled constraints must not turn
// a malformed pending head into an unanchored or verified checkpoint.
func (s ChainState) validateWork() error {
	if s.Pending != (WorkAnchor{}) {
		p := s.Pending
		if !s.Initialized || p.Height <= s.Height || s.Work != "" || s.VerifiedAt != nil ||
			len(p.Hash) != 64 || p.Hash == s.Hash || strings.ToLower(p.Hash) != p.Hash {
			return errors.New("db: inconsistent pending tip")
		}
		if _, err := hex.DecodeString(p.Hash); err != nil {
			return errors.New("db: malformed pending hash")
		}
		_, err := p.score()
		return err
	}
	if s.Work == "" {
		return nil
	} // Empty or incomplete pre-0013 checkpoint.
	if !s.Initialized {
		return errors.New("db: work without a checkpoint")
	}
	_, err := s.WorkAnchor().score()
	return err
}

func (s ChainState) checkPublication(previous ChainState, replacing bool) error {
	if err := s.validateWork(); err != nil {
		return err
	}
	prior := previous.WorkAnchor()
	strict := replacing || previous.Quarantined
	if prior.Work == "" {
		// An incomplete pre-0013 interval can resume by extending its
		// verified prefix. It can never authorize orphan deletion.
		if replacing || previous.Quarantined && !previous.Initialized {
			return errors.New("db: no work bound for branch replacement")
		}
		return nil
	}
	cmp, err := s.WorkAnchor().Compare(prior)
	if err != nil {
		return err
	}
	if cmp < 0 || strict && cmp == 0 {
		return errors.New("db: insufficient work for publication")
	}
	return nil
}
