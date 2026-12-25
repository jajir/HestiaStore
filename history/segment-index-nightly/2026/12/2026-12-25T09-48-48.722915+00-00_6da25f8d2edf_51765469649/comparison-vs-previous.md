# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `6829809.877 ops/s` | `4735231.075 ops/s` | `-30.67%` | `worse` |
| `segment-index-get-live:getMissSync` | `6199663.266 ops/s` | `4298535.136 ops/s` | `-30.67%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `480545.032 ops/s` | `274028.965 ops/s` | `-42.98%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `6279597.101 ops/s` | `3912790.483 ops/s` | `-37.69%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `5761093.819 ops/s` | `3202107.878 ops/s` | `-44.42%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `6398535.859 ops/s` | `4784770.901 ops/s` | `-25.22%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `5257224.828 ops/s` | `3076623.129 ops/s` | `-41.48%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `6913668.586 ops/s` | `4178992.880 ops/s` | `-39.55%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `6003044.610 ops/s` | `4428447.598 ops/s` | `-26.23%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `3230293.519 ops/s` | `2240977.630 ops/s` | `-30.63%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `210.368 ms/op` | `253.951 ms/op` | `+20.72%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `222.443 ms/op` | `265.519 ms/op` | `+19.37%` | `better` |
| `segment-index-lifecycle:openExisting` | `211.273 ms/op` | `248.090 ms/op` | `+17.43%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `699518.955 ops/s` | `565505.739 ops/s` | `-19.16%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `410959.330 ops/s` | `272912.532 ops/s` | `-33.59%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `288559.625 ops/s` | `292593.206 ops/s` | `+1.40%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1790146.096 ops/s` | `1135078.579 ops/s` | `-36.59%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1739755.531 ops/s` | `1102022.847 ops/s` | `-36.66%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `50390.565 ops/s` | `33055.733 ops/s` | `-34.40%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7432.721 ops/s` | `7641.591 ops/s` | `+2.81%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7406.814 ops/s` | `7581.874 ops/s` | `+2.36%` | `neutral` |
| `segment-index-persisted-mutation:deleteSync` | `3716.976 ops/s` | `3589.838 ops/s` | `-3.42%` | `warning` |
| `segment-index-persisted-mutation:putSync` | `3794.640 ops/s` | `3460.817 ops/s` | `-8.80%` | `worse` |
| `segment-index-range-scan:boundedScan` | `18.691 us/op` | `31.782 us/op` | `+70.04%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1215.768 us/op` | `2028.810 us/op` | `+66.87%` | `better` |
| `segment-index-range-scan:sequentialRead` | `2398.178 us/op` | `4025.800 us/op` | `+67.87%` | `better` |
| `segment-merge-sequential:mergeSequential` | `180.589 us/op` | `334.036 us/op` | `+84.97%` | `better` |
