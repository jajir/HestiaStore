# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `4735231.075 ops/s` | `4876607.460 ops/s` | `+2.99%` | `neutral` |
| `segment-index-get-live:getMissSync` | `4298535.136 ops/s` | `4359578.001 ops/s` | `+1.42%` | `neutral` |
| `segment-index-get-multisegment-cold:getHitSync` | `274028.965 ops/s` | `258146.001 ops/s` | `-5.80%` | `warning` |
| `segment-index-get-multisegment-cold:getMissSync` | `3912790.483 ops/s` | `4532317.384 ops/s` | `+15.83%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `3202107.878 ops/s` | `3302986.418 ops/s` | `+3.15%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `4784770.901 ops/s` | `4519321.294 ops/s` | `-5.55%` | `warning` |
| `segment-index-get-persisted:getHitSync` | `3076623.129 ops/s` | `3479514.744 ops/s` | `+13.10%` | `better` |
| `segment-index-get-persisted:getMissSync` | `4178992.880 ops/s` | `4610359.946 ops/s` | `+10.32%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `4428447.598 ops/s` | `4005696.373 ops/s` | `-9.55%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2240977.630 ops/s` | `2078644.561 ops/s` | `-7.24%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `253.951 ms/op` | `251.935 ms/op` | `-0.79%` | `neutral` |
| `segment-index-lifecycle:openAndCompact` | `265.519 ms/op` | `266.830 ms/op` | `+0.49%` | `neutral` |
| `segment-index-lifecycle:openExisting` | `248.090 ms/op` | `247.265 ms/op` | `-0.33%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `565505.739 ops/s` | `572472.614 ops/s` | `+1.23%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `272912.532 ops/s` | `279178.439 ops/s` | `+2.30%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `292593.206 ops/s` | `293294.175 ops/s` | `+0.24%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1135078.579 ops/s` | `1285643.083 ops/s` | `+13.26%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1102022.847 ops/s` | `1254564.965 ops/s` | `+13.84%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `33055.733 ops/s` | `31078.118 ops/s` | `-5.98%` | `warning` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7641.591 ops/s` | `7713.275 ops/s` | `+0.94%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7581.874 ops/s` | `7758.278 ops/s` | `+2.33%` | `neutral` |
| `segment-index-persisted-mutation:deleteSync` | `3589.838 ops/s` | `3588.764 ops/s` | `-0.03%` | `neutral` |
| `segment-index-persisted-mutation:putSync` | `3460.817 ops/s` | `3507.907 ops/s` | `+1.36%` | `neutral` |
| `segment-index-range-scan:boundedScan` | `31.782 us/op` | `31.808 us/op` | `+0.08%` | `neutral` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2028.810 us/op` | `1970.373 us/op` | `-2.88%` | `neutral` |
| `segment-index-range-scan:sequentialRead` | `4025.800 us/op` | `3907.989 us/op` | `-2.93%` | `neutral` |
| `segment-merge-sequential:mergeSequential` | `334.036 us/op` | `335.418 us/op` | `+0.41%` | `neutral` |
