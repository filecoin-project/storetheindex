package metrics

import (
	"net/http"

	logging "github.com/ipfs/go-log/v2"
	"go.opencensus.io/stats"
	"go.opencensus.io/stats/view"
	"go.opencensus.io/tag"

	"contrib.go.opencensus.io/exporter/prometheus"
	promclient "github.com/prometheus/client_golang/prometheus"
)

// Global Tags
var (
	ErrKind, _  = tag.NewKey("errKind")
	Found, _    = tag.NewKey("found")
	Method, _   = tag.NewKey("method")
	AdSource, _ = tag.NewKey("adSource")
	Location, _ = tag.NewKey("location")
	// Signer is the result of checking who signed an advertisement.
	Signer, _ = tag.NewKey("signer")
)

// Values of the Signer tag.
const (
	// SignerProvider: the advertisement is signed by its provider.
	SignerProvider = "provider"
	// SignerAllowedPublisher: the advertisement is signed by another key,
	// which the policy allows to publish for the provider.
	SignerAllowedPublisher = "allowed_publisher"
	// SignerNotAllowed: the advertisement is signed by another key, which the
	// policy does not allow to publish for the provider. It is rejected.
	SignerNotAllowed = "not_allowed"
	// SignerInvalid: the advertisement's signature does not verify. It is
	// rejected.
	SignerInvalid = "invalid"
	// SignerBadProvider: the advertisement's provider is not a valid peer ID,
	// so its signer cannot be checked against it. It is rejected before its
	// signature is checked.
	SignerBadProvider = "bad_provider"
)

// Measures
var (
	FindLatency            = stats.Float64("find/latency", "Time to respond to a find request", stats.UnitMilliseconds)
	IngestChange           = stats.Int64("ingest/change", "Number of syncAdEntries started", stats.UnitDimensionless)
	AdIngestLatency        = stats.Float64("ingest/adsynclatency", "latency of syncAdEntries completed successfully", stats.UnitDimensionless)
	AdIngestErrorCount     = stats.Int64("ingest/adingestError", "Number of errors encountered while processing an ad", stats.UnitDimensionless)
	AdIngestActive         = stats.Int64("ingest/adactive", "Active ingest workers", stats.UnitDimensionless)
	AdIngestSuccessCount   = stats.Int64("ingest/adingestSuccess", "Number of successful ad ingest", stats.UnitDimensionless)
	AdIngestSkippedCount   = stats.Int64("ingest/adingestSkipped", "Number of ads skipped during ingest", stats.UnitDimensionless)
	AdLoadSourceCount      = stats.Int64("ingest/adloadsource", "Number of ads with entries loaded, by data source", stats.UnitDimensionless)
	AdWriteSourceCount     = stats.Int64("ingest/adwritesource", "Number of ads written to the CAR mirror, by data source", stats.UnitDimensionless)
	AdLoadError            = stats.Int64("ingest/adLoadError", "Number of times an ad failed to load", stats.UnitDimensionless)
	CarMirrorReadLatency   = stats.Float64("ingest/carmirrorreadlatency", "Time to read an ad's entries from a CAR mirror", stats.UnitMilliseconds)
	CarMirrorUnusableCount = stats.Int64("ingest/carmirrorunusable", "Number of CAR mirror files rejected as unusable, by source and error kind", stats.UnitDimensionless)
	ProviderFetchLatency   = stats.Float64("ingest/providerfetchlatency", "Time to fetch all of an ad's entries from the publisher", stats.UnitMilliseconds)
	ProviderCount          = stats.Int64("provider/count", "Number of known (registered) providers", stats.UnitDimensionless)
	EntriesSyncLatency     = stats.Float64("ingest/entriessynclatency", "How long it took to sync an Ad's entries", stats.UnitMilliseconds)
	PercentUsage           = stats.Float64("ingest/percentusage", "Percent usage of storage available in value store", stats.UnitDimensionless)
	NonRemoveAdCount       = stats.Int64("ingest/nonremoveadcount", "Number of non-removal advertisements", stats.UnitDimensionless)
	RemoveAdCount          = stats.Int64("ingest/removeadcount", "Number of removal advertisements", stats.UnitDimensionless)
	AdSignerCount          = stats.Int64("ingest/adsigner", "Number of advertisement signature checks, by who signed the advertisement", stats.UnitDimensionless)
)

// Views
var (
	findLatencyView = &view.View{
		Measure:     FindLatency,
		Aggregation: view.Distribution(0, 1, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 200, 300, 400, 500, 1000, 2000, 5000),
		TagKeys:     []tag.Key{Method, Found},
	}
	adIngestLatencyView = &view.View{
		Measure:     AdIngestLatency,
		Aggregation: view.Distribution(0, 1, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 200, 300, 400, 500, 1000, 2000, 5000),
	}
	ingestChangeView = &view.View{
		Measure:     IngestChange,
		Aggregation: view.Count(),
		TagKeys:     []tag.Key{Method},
	}
	providerView = &view.View{
		Measure:     ProviderCount,
		Aggregation: view.LastValue(),
	}
	entriesSyncLatencyView = &view.View{
		Measure:     EntriesSyncLatency,
		Aggregation: view.Distribution(0, 1, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 200, 300, 400, 500, 1000, 2000, 5000),
	}
	adIngestError = &view.View{
		Measure:     AdIngestErrorCount,
		Aggregation: view.Count(),
		TagKeys:     []tag.Key{ErrKind},
	}
	adIngestActive = &view.View{
		Measure:     AdIngestActive,
		Aggregation: view.Distribution(0, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024),
	}
	adIngestSuccess = &view.View{
		Measure:     AdIngestSuccessCount,
		Aggregation: view.Count(),
	}
	adIngestSkipped = &view.View{
		Measure:     AdIngestSkippedCount,
		Aggregation: view.Count(),
	}
	adLoadSource = &view.View{
		Measure:     AdLoadSourceCount,
		Aggregation: view.Count(),
		TagKeys:     []tag.Key{AdSource, Location},
	}
	adWriteSource = &view.View{
		Measure:     AdWriteSourceCount,
		Aggregation: view.Count(),
		TagKeys:     []tag.Key{AdSource, Location},
	}
	adLoadError = &view.View{
		Measure:     AdLoadError,
		Aggregation: view.Count(),
	}
	carMirrorReadLatencyView = &view.View{
		Measure:     CarMirrorReadLatency,
		Aggregation: view.Distribution(0, 1, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 200, 300, 400, 500, 1000, 2000, 5000),
		TagKeys:     []tag.Key{AdSource, Location},
	}
	CarMirrorUnusableView = &view.View{
		Measure:     CarMirrorUnusableCount,
		Aggregation: view.Count(),
		TagKeys:     []tag.Key{AdSource, Location, ErrKind},
	}
	providerFetchLatencyView = &view.View{
		Measure:     ProviderFetchLatency,
		Aggregation: view.Distribution(0, 1, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 200, 300, 400, 500, 1000, 2000, 5000),
	}
	percentUsageView = &view.View{
		Measure:     PercentUsage,
		Aggregation: view.LastValue(),
	}
	nonRemoveAdCountView = &view.View{
		Measure:     NonRemoveAdCount,
		Aggregation: view.LastValue(),
	}
	removeAdCountView = &view.View{
		Measure:     RemoveAdCount,
		Aggregation: view.LastValue(),
	}
	AdSignerView = &view.View{
		Measure:     AdSignerCount,
		Aggregation: view.Count(),
		TagKeys:     []tag.Key{Signer},
	}
)

var log = logging.Logger("indexer/metrics")

// Start creates an HTTP router for serving metric info
func Start(views []*view.View) http.Handler {
	// Register default views
	err := view.Register(
		findLatencyView,
		ingestChangeView,
		providerView,
		entriesSyncLatencyView,
		adIngestLatencyView,
		adIngestError,
		adIngestActive,
		adIngestSkipped,
		adIngestSuccess,
		adLoadSource,
		adWriteSource,
		adLoadError,
		carMirrorReadLatencyView,
		CarMirrorUnusableView,
		providerFetchLatencyView,
		percentUsageView,
		nonRemoveAdCountView,
		removeAdCountView,
		AdSignerView,
	)
	if err != nil {
		log.Errorf("cannot register metrics default views: %s", err)
	}
	// Register other views
	err = view.Register(views...)
	if err != nil {
		log.Errorf("cannot register metrics views: %s", err)
	}
	registry, ok := promclient.DefaultRegisterer.(*promclient.Registry)
	if !ok {
		log.Warnf("failed to export default prometheus registry; some metrics will be unavailable; unexpected type: %T", promclient.DefaultRegisterer)
	}
	exporter, err := prometheus.NewExporter(prometheus.Options{
		Registry:  registry,
		Namespace: "storetheindex",
	})
	if err != nil {
		log.Errorf("could not create the prometheus stats exporter: %v", err)
	}

	return exporter
}
