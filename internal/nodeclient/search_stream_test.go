package nodeclient

import (
	"errors"
	"io"
	"strings"
	"testing"

	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

func TestSingleSearchStopsAtAmbiguity(t *testing.T) {
	for _, tc := range []struct {
		hits int
		end  error
		want int
	}{
		{0, io.EOF, 0}, {1, io.EOF, 1}, {1, io.ErrUnexpectedEOF, 0}, {2, io.EOF, 2},
	} {
		calls := 0
		rows, err := readSearchStream(func() (*tari.HistoricalBlock, error) {
			calls++
			if calls > 2 {
				t.Fatal("drained past ambiguity")
			}
			if calls > tc.hits {
				return nil, tc.end
			}
			return &tari.HistoricalBlock{}, nil
		}, 1)
		if len(rows) != tc.want || (tc.end == io.EOF && err != nil) || (tc.end != io.EOF && !errors.Is(err, tc.end)) {
			t.Errorf("hits %d, end %v: %d rows, err %v", tc.hits, tc.end, len(rows), err)
		}
	}
}

func TestSearchBatchBounded(t *testing.T) {
	for _, size := range []int{0, 1 << 20} {
		row := &tari.PaymentReferenceResponse{Commitment: make([]byte, size)}
		calls := 0
		rows, err := readSearchStream(func() (*tari.PaymentReferenceResponse, error) {
			calls++
			if calls > 1001 {
				t.Fatal("unbounded stream")
			}
			return row, nil
		}, 2)
		if err == nil || rows != nil || size > 0 && calls > 17 {
			t.Fatalf("invalid stream size %d returned %d rows in %d calls: %v", size, len(rows), calls, err)
		}
	}
}

func (*fakeBaseNodeServer) SearchPaymentReferences(req *tari.SearchPaymentReferencesRequest, stream tari.BaseNode_SearchPaymentReferencesServer) error {
	if len(req.PaymentReferenceHex) != 1 || !req.IncludeSpent {
		return nil
	}
	return stream.Send(&tari.PaymentReferenceResponse{
		PaymentReferenceHex: req.PaymentReferenceHex[0],
		IsSpent:             true,
		SpentHeight:         17,
	})
}

func TestPaymentReferenceRequestsSpentOutputs(t *testing.T) {
	c, stop := startFakeServer(t, &fakeBaseNodeServer{})
	defer stop()
	ref := strings.Repeat("4f", 32)
	got, err := c.SearchPaymentReferences(t.Context(), []string{ref})
	if err != nil || len(got) != 1 || got[0].GetPaymentReferenceHex() != ref || !got[0].GetIsSpent() || got[0].GetSpentHeight() != 17 {
		t.Fatalf("spent reference: %v, err %v", got, err)
	}
}
