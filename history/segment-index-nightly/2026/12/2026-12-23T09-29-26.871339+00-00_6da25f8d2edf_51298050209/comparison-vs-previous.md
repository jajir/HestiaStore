# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `3148657.403 ops/s` | `6455932.664 ops/s` | `+105.04%` | `better` |
| `segment-index-get-live:getMissSync` | `2902115.872 ops/s` | `5009340.473 ops/s` | `+72.61%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `306224.517 ops/s` | `362986.045 ops/s` | `+18.54%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `3186414.430 ops/s` | `5653885.736 ops/s` | `+77.44%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `2110368.689 ops/s` | `4292501.307 ops/s` | `+103.40%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `2674314.456 ops/s` | `5512701.416 ops/s` | `+106.14%` | `better` |
| `segment-index-get-persisted:getHitSync` | `2005878.485 ops/s` | `4128268.921 ops/s` | `+105.81%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2793749.502 ops/s` | `5623386.445 ops/s` | `+101.28%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2471906.160 ops/s` | `5079394.798 ops/s` | `+105.48%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1428990.241 ops/s` | `2746375.415 ops/s` | `+92.19%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `130.186 ms/op` | `233.453 ms/op` | `+79.32%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `143.184 ms/op` | `247.032 ms/op` | `+72.53%` | `better` |
| `segment-index-lifecycle:openExisting` | `124.425 ms/op` | `231.148 ms/op` | `+85.77%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `486518.709 ops/s` | `682379.818 ops/s` | `+40.26%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `224952.001 ops/s` | `359868.893 ops/s` | `+59.98%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `261566.707 ops/s` | `322510.925 ops/s` | `+23.30%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `830646.991 ops/s` | `1334914.138 ops/s` | `+60.71%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `789188.099 ops/s` | `1289563.296 ops/s` | `+63.40%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `41458.892 ops/s` | `45350.843 ops/s` | `+9.39%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `6027.257 ops/s` | `8484.473 ops/s` | `+40.77%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `6010.853 ops/s` | `7407.801 ops/s` | `+23.24%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `2681.874 ops/s` | `3650.176 ops/s` | `+36.11%` | `better` |
| `segment-index-persisted-mutation:putSync` | `2664.745 ops/s` | `4227.689 ops/s` | `+58.65%` | `better` |
| `segment-index-range-scan:boundedScan` | `25.987 us/op` | `25.749 us/op` | `-0.91%` | `neutral` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1857.213 us/op` | `1582.133 us/op` | `-14.81%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3475.552 us/op` | `2975.777 us/op` | `-14.38%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `308.820 us/op` | `281.538 us/op` | `-8.83%` | `worse` |
