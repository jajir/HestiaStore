# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `2714726.001 ops/s` | `3160723.924 ops/s` | `+16.43%` | `better` |
| `segment-index-get-live:getMissSync` | `2822076.250 ops/s` | `3752144.082 ops/s` | `+32.96%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `379633.678 ops/s` | `375252.796 ops/s` | `-1.15%` | `neutral` |
| `segment-index-get-multisegment-cold:getMissSync` | `2507681.150 ops/s` | `2705741.488 ops/s` | `+7.90%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `2081763.912 ops/s` | `2438608.774 ops/s` | `+17.14%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `2992140.922 ops/s` | `2645305.138 ops/s` | `-11.59%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `2270630.344 ops/s` | `2522058.833 ops/s` | `+11.07%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2757690.514 ops/s` | `2691128.502 ops/s` | `-2.41%` | `neutral` |
| `segment-index-hot-route-put:putHotRoute` | `3009523.212 ops/s` | `2561711.692 ops/s` | `-14.88%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1457552.824 ops/s` | `1390436.143 ops/s` | `-4.60%` | `warning` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `91.978 ms/op` | `87.916 ms/op` | `-4.42%` | `warning` |
| `segment-index-lifecycle:openAndCompact` | `103.575 ms/op` | `105.038 ms/op` | `+1.41%` | `neutral` |
| `segment-index-lifecycle:openExisting` | `89.736 ms/op` | `85.361 ms/op` | `-4.87%` | `warning` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `589132.848 ops/s` | `619011.652 ops/s` | `+5.07%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `297050.277 ops/s` | `318035.961 ops/s` | `+7.06%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `292082.571 ops/s` | `300975.691 ops/s` | `+3.04%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `968112.392 ops/s` | `1019920.516 ops/s` | `+5.35%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `917995.171 ops/s` | `970439.836 ops/s` | `+5.71%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `50117.221 ops/s` | `49480.681 ops/s` | `-1.27%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `13182.533 ops/s` | `3272.581 ops/s` | `-75.17%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `14093.157 ops/s` | `3454.802 ops/s` | `-75.49%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `6344.046 ops/s` | `2203.810 ops/s` | `-65.26%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `5904.422 ops/s` | `2185.774 ops/s` | `-62.98%` | `worse` |
| `segment-index-range-scan:boundedScan` | `17.574 us/op` | `18.437 us/op` | `+4.91%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1338.381 us/op` | `1471.328 us/op` | `+9.93%` | `better` |
| `segment-index-range-scan:sequentialRead` | `2650.650 us/op` | `2714.834 us/op` | `+2.42%` | `neutral` |
| `segment-merge-sequential:mergeSequential` | `249.229 us/op` | `227.972 us/op` | `-8.53%` | `worse` |
