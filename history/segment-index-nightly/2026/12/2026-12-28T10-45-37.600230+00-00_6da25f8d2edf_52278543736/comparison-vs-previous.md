# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `4646263.600 ops/s` | `7296762.645 ops/s` | `+57.05%` | `better` |
| `segment-index-get-live:getMissSync` | `4209780.189 ops/s` | `6773772.558 ops/s` | `+60.91%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `261229.872 ops/s` | `476880.327 ops/s` | `+82.55%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `4397346.331 ops/s` | `6742951.959 ops/s` | `+53.34%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `3319045.702 ops/s` | `5631317.471 ops/s` | `+69.67%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `4731079.934 ops/s` | `6831679.787 ops/s` | `+44.40%` | `better` |
| `segment-index-get-persisted:getHitSync` | `3647520.868 ops/s` | `5626182.791 ops/s` | `+54.25%` | `better` |
| `segment-index-get-persisted:getMissSync` | `4256200.300 ops/s` | `6567127.848 ops/s` | `+54.30%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `4483110.440 ops/s` | `6033754.277 ops/s` | `+34.59%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2066402.319 ops/s` | `3098842.714 ops/s` | `+49.96%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `252.342 ms/op` | `208.749 ms/op` | `-17.28%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `267.548 ms/op` | `222.856 ms/op` | `-16.70%` | `worse` |
| `segment-index-lifecycle:openExisting` | `249.930 ms/op` | `208.808 ms/op` | `-16.45%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `575193.955 ops/s` | `715587.551 ops/s` | `+24.41%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `292771.589 ops/s` | `429101.536 ops/s` | `+46.57%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `282422.366 ops/s` | `286486.015 ops/s` | `+1.44%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1250028.888 ops/s` | `2026183.529 ops/s` | `+62.09%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1216515.923 ops/s` | `1977271.009 ops/s` | `+62.54%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `33512.965 ops/s` | `48912.520 ops/s` | `+45.95%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7788.614 ops/s` | `8211.844 ops/s` | `+5.43%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7918.013 ops/s` | `8419.427 ops/s` | `+6.33%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `3601.745 ops/s` | `3922.557 ops/s` | `+8.91%` | `better` |
| `segment-index-persisted-mutation:putSync` | `3558.764 ops/s` | `3899.881 ops/s` | `+9.59%` | `better` |
| `segment-index-range-scan:boundedScan` | `32.307 us/op` | `16.454 us/op` | `-49.07%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2001.954 us/op` | `1133.225 us/op` | `-43.39%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3946.478 us/op` | `2188.125 us/op` | `-44.55%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `336.907 us/op` | `172.423 us/op` | `-48.82%` | `worse` |
