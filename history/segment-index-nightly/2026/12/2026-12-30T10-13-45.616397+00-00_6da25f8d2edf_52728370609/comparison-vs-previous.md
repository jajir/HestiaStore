# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `2782496.558 ops/s` | `4630191.548 ops/s` | `+66.40%` | `better` |
| `segment-index-get-live:getMissSync` | `2586132.790 ops/s` | `4459334.889 ops/s` | `+72.43%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `251400.325 ops/s` | `264136.720 ops/s` | `+5.07%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `2877149.232 ops/s` | `4325531.743 ops/s` | `+50.34%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `2214878.441 ops/s` | `3595266.618 ops/s` | `+62.32%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `3189551.460 ops/s` | `4403411.080 ops/s` | `+38.06%` | `better` |
| `segment-index-get-persisted:getHitSync` | `2104326.124 ops/s` | `3133139.613 ops/s` | `+48.89%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2638578.104 ops/s` | `4649480.931 ops/s` | `+76.21%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2523840.213 ops/s` | `4222676.703 ops/s` | `+67.31%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1478420.622 ops/s` | `2126403.772 ops/s` | `+43.83%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `131.352 ms/op` | `254.279 ms/op` | `+93.59%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `147.218 ms/op` | `269.155 ms/op` | `+82.83%` | `better` |
| `segment-index-lifecycle:openExisting` | `128.833 ms/op` | `250.220 ms/op` | `+94.22%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `465633.992 ops/s` | `548725.822 ops/s` | `+17.84%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `216281.002 ops/s` | `264185.435 ops/s` | `+22.15%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `249352.991 ops/s` | `284540.386 ops/s` | `+14.11%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `842120.958 ops/s` | `1133939.255 ops/s` | `+34.65%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `805145.621 ops/s` | `1098226.870 ops/s` | `+36.40%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `36975.336 ops/s` | `35712.385 ops/s` | `-3.42%` | `warning` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `8405.317 ops/s` | `7742.666 ops/s` | `-7.88%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `8152.471 ops/s` | `7633.888 ops/s` | `-6.36%` | `warning` |
| `segment-index-persisted-mutation:deleteSync` | `3660.757 ops/s` | `3575.128 ops/s` | `-2.34%` | `neutral` |
| `segment-index-persisted-mutation:putSync` | `3511.453 ops/s` | `3441.626 ops/s` | `-1.99%` | `neutral` |
| `segment-index-range-scan:boundedScan` | `28.317 us/op` | `30.512 us/op` | `+7.75%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2057.573 us/op` | `2028.793 us/op` | `-1.40%` | `neutral` |
| `segment-index-range-scan:sequentialRead` | `4032.830 us/op` | `3916.702 us/op` | `-2.88%` | `neutral` |
| `segment-merge-sequential:mergeSequential` | `337.304 us/op` | `335.269 us/op` | `-0.60%` | `neutral` |
