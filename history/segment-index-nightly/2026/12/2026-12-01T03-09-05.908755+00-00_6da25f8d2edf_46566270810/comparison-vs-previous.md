# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `4832511.702 ops/s` | `2708251.531 ops/s` | `-43.96%` | `worse` |
| `segment-index-get-live:getMissSync` | `4553178.630 ops/s` | `2714321.375 ops/s` | `-40.39%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `283448.111 ops/s` | `398371.508 ops/s` | `+40.54%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `4243084.899 ops/s` | `2455068.785 ops/s` | `-42.14%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `3474008.618 ops/s` | `2274104.924 ops/s` | `-34.54%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `4064261.205 ops/s` | `2409913.109 ops/s` | `-40.70%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `3084224.455 ops/s` | `2035058.336 ops/s` | `-34.02%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `4635637.675 ops/s` | `2506489.950 ops/s` | `-45.93%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `4295973.224 ops/s` | `2542534.236 ops/s` | `-40.82%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2130441.430 ops/s` | `1270974.441 ops/s` | `-40.34%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `240.733 ms/op` | `89.896 ms/op` | `-62.66%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `256.368 ms/op` | `103.242 ms/op` | `-59.73%` | `worse` |
| `segment-index-lifecycle:openExisting` | `235.124 ms/op` | `87.674 ms/op` | `-62.71%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `566829.042 ops/s` | `597558.665 ops/s` | `+5.42%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `278843.451 ops/s` | `312569.198 ops/s` | `+12.09%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `287985.591 ops/s` | `284989.466 ops/s` | `-1.04%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1162004.630 ops/s` | `1037984.139 ops/s` | `-10.67%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1128025.567 ops/s` | `989073.021 ops/s` | `-12.32%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `33979.064 ops/s` | `48911.118 ops/s` | `+43.94%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7017.870 ops/s` | `13200.721 ops/s` | `+88.10%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7116.449 ops/s` | `14316.054 ops/s` | `+101.17%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `3089.306 ops/s` | `5729.388 ops/s` | `+85.46%` | `better` |
| `segment-index-persisted-mutation:putSync` | `3102.511 ops/s` | `5751.980 ops/s` | `+85.40%` | `better` |
| `segment-index-range-scan:boundedScan` | `32.641 us/op` | `17.859 us/op` | `-45.29%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2026.027 us/op` | `1364.831 us/op` | `-32.64%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3912.137 us/op` | `2634.421 us/op` | `-32.66%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `333.871 us/op` | `240.373 us/op` | `-28.00%` | `worse` |
