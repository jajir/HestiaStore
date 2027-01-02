# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `5014735.390 ops/s` | `3073577.458 ops/s` | `-38.71%` | `worse` |
| `segment-index-get-live:getMissSync` | `4391162.439 ops/s` | `2595927.322 ops/s` | `-40.88%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `270548.225 ops/s` | `299343.635 ops/s` | `+10.64%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `4283710.550 ops/s` | `2853105.724 ops/s` | `-33.40%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `3380159.082 ops/s` | `2060175.067 ops/s` | `-39.05%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `4611135.285 ops/s` | `2741180.125 ops/s` | `-40.55%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `3155829.397 ops/s` | `1884981.151 ops/s` | `-40.27%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `4885310.570 ops/s` | `2123532.425 ops/s` | `-56.53%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `4113203.124 ops/s` | `2646139.095 ops/s` | `-35.67%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2345445.428 ops/s` | `1286389.367 ops/s` | `-45.15%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `251.071 ms/op` | `127.231 ms/op` | `-49.32%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `268.180 ms/op` | `146.902 ms/op` | `-45.22%` | `worse` |
| `segment-index-lifecycle:openExisting` | `250.519 ms/op` | `125.028 ms/op` | `-50.09%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `563579.651 ops/s` | `494720.351 ops/s` | `-12.22%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `277280.613 ops/s` | `223485.456 ops/s` | `-19.40%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `286299.038 ops/s` | `271234.895 ops/s` | `-5.26%` | `warning` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1162172.065 ops/s` | `924394.474 ops/s` | `-20.46%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1126855.092 ops/s` | `884921.192 ops/s` | `-21.47%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `35316.973 ops/s` | `39473.282 ops/s` | `+11.77%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7576.685 ops/s` | `5717.072 ops/s` | `-24.54%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7682.731 ops/s` | `5859.253 ops/s` | `-23.73%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `3560.043 ops/s` | `2573.935 ops/s` | `-27.70%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `3421.947 ops/s` | `2533.742 ops/s` | `-25.96%` | `worse` |
| `segment-index-range-scan:boundedScan` | `29.866 us/op` | `26.872 us/op` | `-10.03%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2023.778 us/op` | `1823.971 us/op` | `-9.87%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3870.907 us/op` | `3598.258 us/op` | `-7.04%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `336.612 us/op` | `308.429 us/op` | `-8.37%` | `worse` |
