# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `4876607.460 ops/s` | `4646263.600 ops/s` | `-4.72%` | `warning` |
| `segment-index-get-live:getMissSync` | `4359578.001 ops/s` | `4209780.189 ops/s` | `-3.44%` | `warning` |
| `segment-index-get-multisegment-cold:getHitSync` | `258146.001 ops/s` | `261229.872 ops/s` | `+1.19%` | `neutral` |
| `segment-index-get-multisegment-cold:getMissSync` | `4532317.384 ops/s` | `4397346.331 ops/s` | `-2.98%` | `neutral` |
| `segment-index-get-multisegment-hot:getHitSync` | `3302986.418 ops/s` | `3319045.702 ops/s` | `+0.49%` | `neutral` |
| `segment-index-get-multisegment-hot:getMissSync` | `4519321.294 ops/s` | `4731079.934 ops/s` | `+4.69%` | `better` |
| `segment-index-get-persisted:getHitSync` | `3479514.744 ops/s` | `3647520.868 ops/s` | `+4.83%` | `better` |
| `segment-index-get-persisted:getMissSync` | `4610359.946 ops/s` | `4256200.300 ops/s` | `-7.68%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `4005696.373 ops/s` | `4483110.440 ops/s` | `+11.92%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2078644.561 ops/s` | `2066402.319 ops/s` | `-0.59%` | `neutral` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `251.935 ms/op` | `252.342 ms/op` | `+0.16%` | `neutral` |
| `segment-index-lifecycle:openAndCompact` | `266.830 ms/op` | `267.548 ms/op` | `+0.27%` | `neutral` |
| `segment-index-lifecycle:openExisting` | `247.265 ms/op` | `249.930 ms/op` | `+1.08%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `572472.614 ops/s` | `575193.955 ops/s` | `+0.48%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `279178.439 ops/s` | `292771.589 ops/s` | `+4.87%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `293294.175 ops/s` | `282422.366 ops/s` | `-3.71%` | `warning` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1285643.083 ops/s` | `1250028.888 ops/s` | `-2.77%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1254564.965 ops/s` | `1216515.923 ops/s` | `-3.03%` | `warning` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `31078.118 ops/s` | `33512.965 ops/s` | `+7.83%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7713.275 ops/s` | `7788.614 ops/s` | `+0.98%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7758.278 ops/s` | `7918.013 ops/s` | `+2.06%` | `neutral` |
| `segment-index-persisted-mutation:deleteSync` | `3588.764 ops/s` | `3601.745 ops/s` | `+0.36%` | `neutral` |
| `segment-index-persisted-mutation:putSync` | `3507.907 ops/s` | `3558.764 ops/s` | `+1.45%` | `neutral` |
| `segment-index-range-scan:boundedScan` | `31.808 us/op` | `32.307 us/op` | `+1.57%` | `neutral` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1970.373 us/op` | `2001.954 us/op` | `+1.60%` | `neutral` |
| `segment-index-range-scan:sequentialRead` | `3907.989 us/op` | `3946.478 us/op` | `+0.98%` | `neutral` |
| `segment-merge-sequential:mergeSequential` | `335.418 us/op` | `336.907 us/op` | `+0.44%` | `neutral` |
