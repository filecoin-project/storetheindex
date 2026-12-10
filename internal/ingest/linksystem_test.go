package ingest

import (
	"sync"
	"testing"

	"github.com/ipni/go-libipni/ingest/schema"
	"github.com/ipni/go-libipni/metadata"
	"github.com/ipni/storetheindex/config"
	"github.com/ipni/storetheindex/internal/metrics"
	"github.com/ipni/storetheindex/internal/registry"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.opencensus.io/stats/view"
)

var (
	registerAdSignerViewOnce sync.Once
	adSignerViewRegisterErr  error
)

// adSignerCount returns the count of advertisement signature checks with the
// given result.
func adSignerCount(t *testing.T, result string) int64 {
	t.Helper()
	registerAdSignerViewOnce.Do(func() {
		adSignerViewRegisterErr = view.Register(metrics.AdSignerView)
	})
	require.NoError(t, adSignerViewRegisterErr)
	rows, err := view.RetrieveData(metrics.AdSignerCount.Name())
	require.NoError(t, err)
	var total int64
	for _, row := range rows {
		for _, tg := range row.Tags {
			if tg.Key == metrics.Signer && tg.Value == result {
				data, ok := row.Data.(*view.CountData)
				require.True(t, ok)
				total += data.Value
			}
		}
	}
	return total
}

func TestVerifyAdvertisementCountsSigner(t *testing.T) {
	newKey := func() (crypto.PrivKey, peer.ID) {
		key, _, err := crypto.GenerateEd25519Key(nil)
		require.NoError(t, err)
		id, err := peer.IDFromPrivateKey(key)
		require.NoError(t, err)
		return key, id
	}
	provKey, provID := newKey()
	pubKey, pubID := newKey()
	otherKey, _ := newKey()

	reg, err := registry.New(t.Context(), config.Discovery{
		Policy: config.Policy{
			Allow:   true,
			Publish: false,
			PublishersForProvider: []config.PublishersPolicy{{
				Provider: provID.String(),
				Allow:    false,
				Except:   []string{pubID.String()},
			}},
		},
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { reg.Close() })

	md := metadata.Default.New(metadata.Bitswap{})
	mdBytes, err := md.MarshalBinary()
	require.NoError(t, err)
	signedAd := func(key crypto.PrivKey) schema.Advertisement {
		ad := schema.Advertisement{
			Provider:  provID.String(),
			Addresses: []string{"/ip4/192.0.2.2/tcp/1234"},
			Entries:   schema.NoEntries,
			ContextID: []byte("ctx"),
			Metadata:  mdBytes,
		}
		require.NoError(t, ad.Sign(key))
		return ad
	}
	verify := func(ad schema.Advertisement) error {
		n, err := ad.ToNode()
		require.NoError(t, err)
		_, err = verifyAdvertisement(n, reg)
		return err
	}

	tests := []struct {
		name    string
		ad      func() schema.Advertisement
		result  string
		wantErr error
	}{
		{"signed by provider", func() schema.Advertisement { return signedAd(provKey) }, metrics.SignerProvider, nil},
		{"signed by allowed publisher", func() schema.Advertisement { return signedAd(pubKey) }, metrics.SignerAllowedPublisher, nil},
		{"signed by another key", func() schema.Advertisement { return signedAd(otherKey) }, metrics.SignerNotAllowed, errPublishNotAllowed},
		{"invalid signature", func() schema.Advertisement {
			// Addresses are covered by the signature.
			ad := signedAd(provKey)
			ad.Addresses = []string{"/ip4/192.0.2.1/tcp/1234"}
			return ad
		}, metrics.SignerInvalid, errInvalidAdvertSignature},
		{"provider is not a peer ID", func() schema.Advertisement {
			// Signed correctly, but rejected before the signature check.
			ad := signedAd(provKey)
			ad.Provider = "not a peer ID"
			require.NoError(t, ad.Sign(provKey))
			return ad
		}, metrics.SignerBadProvider, errBadAdvert},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := map[string]int64{}
			for _, r := range []string{metrics.SignerProvider, metrics.SignerAllowedPublisher, metrics.SignerNotAllowed, metrics.SignerInvalid, metrics.SignerBadProvider} {
				before[r] = adSignerCount(t, r)
			}
			err := verify(tc.ad())
			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
			}
			for r, n := range before {
				want := n
				if r == tc.result {
					want++
				}
				require.Equal(t, want, adSignerCount(t, r), "result %s", r)
			}
		})
	}
}
