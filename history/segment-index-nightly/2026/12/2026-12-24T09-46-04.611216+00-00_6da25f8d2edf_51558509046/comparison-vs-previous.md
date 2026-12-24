# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `6455932.664 ops/s` | `6829809.877 ops/s` | `+5.79%` | `better` |
| `segment-index-get-live:getMissSync` | `5009340.473 ops/s` | `6199663.266 ops/s` | `+23.76%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `362986.045 ops/s` | `480545.032 ops/s` | `+32.39%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `5653885.736 ops/s` | `6279597.101 ops/s` | `+11.07%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `4292501.307 ops/s` | `5761093.819 ops/s` | `+34.21%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `5512701.416 ops/s` | `6398535.859 ops/s` | `+16.07%` | `better` |
| `segment-index-get-persisted:getHitSync` | `4128268.921 ops/s` | `5257224.828 ops/s` | `+27.35%` | `better` |
| `segment-index-get-persisted:getMissSync` | `5623386.445 ops/s` | `6913668.586 ops/s` | `+22.94%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `5079394.798 ops/s` | `6003044.610 ops/s` | `+18.18%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2746375.415 ops/s` | `3230293.519 ops/s` | `+17.62%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `233.453 ms/op` | `210.368 ms/op` | `-9.89%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `247.032 ms/op` | `222.443 ms/op` | `-9.95%` | `worse` |
| `segment-index-lifecycle:openExisting` | `231.148 ms/op` | `211.273 ms/op` | `-8.60%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `682379.818 ops/s` | `699518.955 ops/s` | `+2.51%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `359868.893 ops/s` | `410959.330 ops/s` | `+14.20%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `322510.925 ops/s` | `288559.625 ops/s` | `-10.53%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1334914.138 ops/s` | `1790146.096 ops/s` | `+34.10%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1289563.296 ops/s` | `1739755.531 ops/s` | `+34.91%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `45350.843 ops/s` | `50390.565 ops/s` | `+11.11%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `8484.473 ops/s` | `7432.721 ops/s` | `-12.40%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7407.801 ops/s` | `7406.814 ops/s` | `-0.01%` | `neutral` |
| `segment-index-persisted-mutation:deleteSync` | `3650.176 ops/s` | `3716.976 ops/s` | `+1.83%` | `neutral` |
| `segment-index-persisted-mutation:putSync` | `4227.689 ops/s` | `3794.640 ops/s` | `-10.24%` | `worse` |
| `segment-index-range-scan:boundedScan` | `25.749 us/op` | `18.691 us/op` | `-27.41%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1582.133 us/op` | `1215.768 us/op` | `-23.16%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `2975.777 us/op` | `2398.178 us/op` | `-19.41%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `281.538 us/op` | `180.589 us/op` | `-35.86%` | `worse` |
