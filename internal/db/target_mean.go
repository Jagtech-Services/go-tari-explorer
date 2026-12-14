package db

import (
	"errors"
	"math/big"
)

// A sum of valid uint64 targets can exceed uint64 even for two blocks.
type targetAggregate struct {
	sum   *string
	known int64
}

// mean converts the same exact ratio independently to a binary64 number
// for plots and a fixed two-place string for tables. Halfway cases round
// to the even last digit, including when the whole part exceeds 2^53.
func (a targetAggregate) mean() (*float64, *string, error) {
	if a.known == 0 {
		return nil, nil, nil
	}
	var sum big.Int
	if a.sum == nil || a.known < 0 {
		return nil, nil, errors.New("db: missing target sum or invalid count")
	}
	count := big.NewInt(a.known)
	if _, ok := sum.SetString(*a.sum, 10); !ok || sum.Cmp(count) < 0 {
		return nil, nil, errors.New("db: invalid target sum")
	}
	approx, _ := new(big.Rat).SetFrac(&sum, count).Float64()
	var hundredths, remainder big.Int
	hundredths.Mul(&sum, big.NewInt(100))
	hundredths.QuoRem(&hundredths, count, &remainder)
	cmp := remainder.Lsh(&remainder, 1).Cmp(count)
	if cmp > 0 || (cmp == 0 && hundredths.Bit(0) == 1) {
		hundredths.Add(&hundredths, big.NewInt(1))
	}
	// Each known raw target is a positive integer, so the mean is at least one.
	digits := hundredths.String()
	split := len(digits) - 2
	decimal := digits[:split] + "." + digits[split:]
	return &approx, &decimal, nil
}
