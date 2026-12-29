# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `7296762.645 ops/s` | `2782496.558 ops/s` | `-61.87%` | `worse` |
| `segment-index-get-live:getMissSync` | `6773772.558 ops/s` | `2586132.790 ops/s` | `-61.82%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `476880.327 ops/s` | `251400.325 ops/s` | `-47.28%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `6742951.959 ops/s` | `2877149.232 ops/s` | `-57.33%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `5631317.471 ops/s` | `2214878.441 ops/s` | `-60.67%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `6831679.787 ops/s` | `3189551.460 ops/s` | `-53.31%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `5626182.791 ops/s` | `2104326.124 ops/s` | `-62.60%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `6567127.848 ops/s` | `2638578.104 ops/s` | `-59.82%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `6033754.277 ops/s` | `2523840.213 ops/s` | `-58.17%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `3098842.714 ops/s` | `1478420.622 ops/s` | `-52.29%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `208.749 ms/op` | `131.352 ms/op` | `-37.08%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `222.856 ms/op` | `147.218 ms/op` | `-33.94%` | `worse` |
| `segment-index-lifecycle:openExisting` | `208.808 ms/op` | `128.833 ms/op` | `-38.30%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `715587.551 ops/s` | `465633.992 ops/s` | `-34.93%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `429101.536 ops/s` | `216281.002 ops/s` | `-49.60%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `286486.015 ops/s` | `249352.991 ops/s` | `-12.96%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `2026183.529 ops/s` | `842120.958 ops/s` | `-58.44%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1977271.009 ops/s` | `805145.621 ops/s` | `-59.28%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `48912.520 ops/s` | `36975.336 ops/s` | `-24.41%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `8211.844 ops/s` | `8405.317 ops/s` | `+2.36%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:putSync` | `8419.427 ops/s` | `8152.471 ops/s` | `-3.17%` | `warning` |
| `segment-index-persisted-mutation:deleteSync` | `3922.557 ops/s` | `3660.757 ops/s` | `-6.67%` | `warning` |
| `segment-index-persisted-mutation:putSync` | `3899.881 ops/s` | `3511.453 ops/s` | `-9.96%` | `worse` |
| `segment-index-range-scan:boundedScan` | `16.454 us/op` | `28.317 us/op` | `+72.10%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1133.225 us/op` | `2057.573 us/op` | `+81.57%` | `better` |
| `segment-index-range-scan:sequentialRead` | `2188.125 us/op` | `4032.830 us/op` | `+84.31%` | `better` |
| `segment-merge-sequential:mergeSequential` | `172.423 us/op` | `337.304 us/op` | `+95.63%` | `better` |
