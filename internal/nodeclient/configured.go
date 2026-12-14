package nodeclient

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

// ParseIdentity validates the configured network byte and/or trusted genesis
// hash. MainNet's network byte is zero, distinct from an unspecified network.
func ParseIdentity(network, genesis string) (*uint32, error) {
	if genesis != "" {
		b, err := hex.DecodeString(genesis)
		if err != nil || len(b) != 32 {
			return nil, errors.New("nodeclient: genesis hash must be exactly 32 hex-encoded bytes")
		}
	}
	if network == "" {
		if genesis == "" {
			return nil, errors.New("nodeclient: configure TARI_EXPLORER_NETWORK or TARI_EXPLORER_GENESIS_HASH")
		}
		return nil, nil
	}
	value, err := strconv.ParseUint(network, 10, 8)
	if err != nil {
		return nil, errors.New("nodeclient: expected network must be a decimal byte")
	}
	n := uint32(value)
	return &n, nil
}

// AllowUnsyncedLocalNetFromEnv reads the explicit fixture opt-in. The
// exemption is checked against GetVersion, never the address or a label.
func AllowUnsyncedLocalNetFromEnv() (bool, error) {
	raw := os.Getenv("TARI_EXPLORER_ALLOW_UNSYNCED_LOCALNET")
	if raw == "" {
		return false, nil
	}
	allow, err := strconv.ParseBool(raw)
	if err != nil {
		return false, errors.New("nodeclient: TARI_EXPLORER_ALLOW_UNSYNCED_LOCALNET must be boolean")
	}
	return allow, nil
}

// NewConfigured is for live server and poller reads. Canonical writers must
// use Candidates with the database's pinned genesis and fresh observations.
func NewConfigured(hosts []string, opts ...grpc.DialOption) (*Client, error) {
	genesis := strings.ToLower(os.Getenv("TARI_EXPLORER_GENESIS_HASH"))
	network, err := ParseIdentity(os.Getenv("TARI_EXPLORER_NETWORK"), genesis)
	if err != nil {
		return nil, err
	}
	allow, err := AllowUnsyncedLocalNetFromEnv()
	if err != nil {
		return nil, err
	}
	c, err := New(hosts, opts...)
	if err != nil {
		return nil, err
	}
	c.ExpectedNetwork = network
	c.AllowUnsyncedLocalNet = allow
	c.genesis = genesis
	c.live = make([]liveCheck, len(hosts))
	return c, nil
}

const liveCheckTTL = 15 * time.Second

// SetGenesisSource binds live reads to the canonical database as well as
// the operator's configured identity. Call once on a NewConfigured client
// before use. An empty database keeps the configured identity in effect.
func (c *Client) SetGenesisSource(read func(context.Context) (string, error)) {
	c.genesisSource = read
}

func (c *Client) liveGenesis(ctx context.Context) (string, error) {
	if c.genesisSource == nil {
		return c.genesis, nil
	}
	hash, err := c.genesisSource(ctx)
	if err != nil {
		return "", err
	}
	if hash == "" {
		return c.genesis, nil
	}
	if c.genesis != "" && hash != c.genesis {
		return "", errors.New("nodeclient: configured genesis differs from database")
	}
	return hash, nil
}

type liveCheck struct {
	conn    *grpc.ClientConn
	until   time.Time
	pending chan struct{}
	pruned  bool
}

// Verify each failover destination separately. Coalesce concurrent probes,
// never cache failures, and keep slow calls outside the connection mutex.
// Return the pruning status from the same probe that approved this connection.
func (c *Client) checkLive(ctx context.Context, i int, conn *grpc.ClientConn) (bool, error) {
	if c.live == nil {
		return false, nil
	}
	entry := &c.live[i]
	for {
		c.mu.Lock()
		if entry.conn == conn && time.Now().Before(entry.until) && conn.GetState() == connectivity.Ready {
			pruned := entry.pruned
			c.mu.Unlock()
			return pruned, nil
		}
		if wait := entry.pending; wait != nil {
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-wait:
				continue
			}
		}
		entry.pending = make(chan struct{})
		entry.conn = nil
		c.mu.Unlock()
		var peer *Candidate
		genesis, err := c.liveGenesis(ctx)
		if err == nil {
			peer, err = c.probe(ctx, i, conn, genesis)
		}
		pruned := err == nil && peer.Tip.Metadata.PrunedHeight > 0
		c.mu.Lock()
		if err == nil {
			entry.conn = conn
			entry.until = time.Now().Add(liveCheckTTL)
			entry.pruned = pruned
		}
		close(entry.pending)
		entry.pending = nil
		c.mu.Unlock()
		return pruned, err
	}
}
