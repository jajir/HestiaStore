# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `2708251.531 ops/s` | `2714726.001 ops/s` | `+0.24%` | `neutral` |
| `segment-index-get-live:getMissSync` | `2714321.375 ops/s` | `2822076.250 ops/s` | `+3.97%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `398371.508 ops/s` | `379633.678 ops/s` | `-4.70%` | `warning` |
| `segment-index-get-multisegment-cold:getMissSync` | `2455068.785 ops/s` | `2507681.150 ops/s` | `+2.14%` | `neutral` |
| `segment-index-get-multisegment-hot:getHitSync` | `2274104.924 ops/s` | `2081763.912 ops/s` | `-8.46%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `2409913.109 ops/s` | `2992140.922 ops/s` | `+24.16%` | `better` |
| `segment-index-get-persisted:getHitSync` | `2035058.336 ops/s` | `2270630.344 ops/s` | `+11.58%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2506489.950 ops/s` | `2757690.514 ops/s` | `+10.02%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2542534.236 ops/s` | `3009523.212 ops/s` | `+18.37%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1270974.441 ops/s` | `1457552.824 ops/s` | `+14.68%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `89.896 ms/op` | `91.978 ms/op` | `+2.31%` | `neutral` |
| `segment-index-lifecycle:openAndCompact` | `103.242 ms/op` | `103.575 ms/op` | `+0.32%` | `neutral` |
| `segment-index-lifecycle:openExisting` | `87.674 ms/op` | `89.736 ms/op` | `+2.35%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `597558.665 ops/s` | `589132.848 ops/s` | `-1.41%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `312569.198 ops/s` | `297050.277 ops/s` | `-4.96%` | `warning` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `284989.466 ops/s` | `292082.571 ops/s` | `+2.49%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1037984.139 ops/s` | `968112.392 ops/s` | `-6.73%` | `warning` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `989073.021 ops/s` | `917995.171 ops/s` | `-7.19%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `48911.118 ops/s` | `50117.221 ops/s` | `+2.47%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `13200.721 ops/s` | `13182.533 ops/s` | `-0.14%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:putSync` | `14316.054 ops/s` | `14093.157 ops/s` | `-1.56%` | `neutral` |
| `segment-index-persisted-mutation:deleteSync` | `5729.388 ops/s` | `6344.046 ops/s` | `+10.73%` | `better` |
| `segment-index-persisted-mutation:putSync` | `5751.980 ops/s` | `5904.422 ops/s` | `+2.65%` | `neutral` |
| `segment-index-range-scan:boundedScan` | `17.859 us/op` | `17.574 us/op` | `-1.59%` | `neutral` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1364.831 us/op` | `1338.381 us/op` | `-1.94%` | `neutral` |
| `segment-index-range-scan:sequentialRead` | `2634.421 us/op` | `2650.650 us/op` | `+0.62%` | `neutral` |
| `segment-merge-sequential:mergeSequential` | `240.373 us/op` | `249.229 us/op` | `+3.68%` | `better` |
