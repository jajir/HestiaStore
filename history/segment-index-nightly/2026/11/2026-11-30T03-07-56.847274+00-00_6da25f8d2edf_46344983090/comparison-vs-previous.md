# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `2484751.916 ops/s` | `4832511.702 ops/s` | `+94.49%` | `better` |
| `segment-index-get-live:getMissSync` | `2646447.128 ops/s` | `4553178.630 ops/s` | `+72.05%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `386468.874 ops/s` | `283448.111 ops/s` | `-26.66%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `2727961.817 ops/s` | `4243084.899 ops/s` | `+55.54%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `2272803.648 ops/s` | `3474008.618 ops/s` | `+52.85%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `2653195.263 ops/s` | `4064261.205 ops/s` | `+53.18%` | `better` |
| `segment-index-get-persisted:getHitSync` | `1957001.006 ops/s` | `3084224.455 ops/s` | `+57.60%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2119672.670 ops/s` | `4635637.675 ops/s` | `+118.70%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2758026.862 ops/s` | `4295973.224 ops/s` | `+55.76%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1324110.400 ops/s` | `2130441.430 ops/s` | `+60.90%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `86.659 ms/op` | `240.733 ms/op` | `+177.79%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `99.287 ms/op` | `256.368 ms/op` | `+158.21%` | `better` |
| `segment-index-lifecycle:openExisting` | `84.228 ms/op` | `235.124 ms/op` | `+179.15%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `582446.995 ops/s` | `566829.042 ops/s` | `-2.68%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `292750.005 ops/s` | `278843.451 ops/s` | `-4.75%` | `warning` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `289696.990 ops/s` | `287985.591 ops/s` | `-0.59%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1034712.850 ops/s` | `1162004.630 ops/s` | `+12.30%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `987141.161 ops/s` | `1128025.567 ops/s` | `+14.27%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `47571.690 ops/s` | `33979.064 ops/s` | `-28.57%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `12466.253 ops/s` | `7017.870 ops/s` | `-43.71%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `13844.736 ops/s` | `7116.449 ops/s` | `-48.60%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `6319.202 ops/s` | `3089.306 ops/s` | `-51.11%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `5902.356 ops/s` | `3102.511 ops/s` | `-47.44%` | `worse` |
| `segment-index-range-scan:boundedScan` | `19.967 us/op` | `32.641 us/op` | `+63.47%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1319.792 us/op` | `2026.027 us/op` | `+53.51%` | `better` |
| `segment-index-range-scan:sequentialRead` | `2597.083 us/op` | `3912.137 us/op` | `+50.64%` | `better` |
| `segment-merge-sequential:mergeSequential` | `242.444 us/op` | `333.871 us/op` | `+37.71%` | `better` |
