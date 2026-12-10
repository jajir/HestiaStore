# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `4786181.936 ops/s` | `6488757.027 ops/s` | `+35.57%` | `better` |
| `segment-index-get-live:getMissSync` | `4119320.090 ops/s` | `5860880.651 ops/s` | `+42.28%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `268282.472 ops/s` | `460128.935 ops/s` | `+71.51%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `4281186.681 ops/s` | `6261388.238 ops/s` | `+46.25%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `3540140.805 ops/s` | `5054582.799 ops/s` | `+42.78%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `4473051.434 ops/s` | `6049142.300 ops/s` | `+35.24%` | `better` |
| `segment-index-get-persisted:getHitSync` | `2992506.734 ops/s` | `5641301.597 ops/s` | `+88.51%` | `better` |
| `segment-index-get-persisted:getMissSync` | `4354496.039 ops/s` | `6625761.766 ops/s` | `+52.16%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `3851808.533 ops/s` | `5465569.887 ops/s` | `+41.90%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1997875.276 ops/s` | `2987243.231 ops/s` | `+49.52%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `255.411 ms/op` | `220.314 ms/op` | `-13.74%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `269.176 ms/op` | `234.762 ms/op` | `-12.78%` | `worse` |
| `segment-index-lifecycle:openExisting` | `250.660 ms/op` | `221.050 ms/op` | `-11.81%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `547888.192 ops/s` | `645204.888 ops/s` | `+17.76%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `263050.274 ops/s` | `354944.989 ops/s` | `+34.93%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `284837.918 ops/s` | `290259.899 ops/s` | `+1.90%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1137036.105 ops/s` | `1022837.390 ops/s` | `-10.04%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1101918.978 ops/s` | `976521.886 ops/s` | `-11.38%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `35117.127 ops/s` | `46315.504 ops/s` | `+31.89%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7127.049 ops/s` | `8039.425 ops/s` | `+12.80%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7291.771 ops/s` | `7483.828 ops/s` | `+2.63%` | `neutral` |
| `segment-index-persisted-mutation:deleteSync` | `3351.531 ops/s` | `3367.778 ops/s` | `+0.48%` | `neutral` |
| `segment-index-persisted-mutation:putSync` | `3294.867 ops/s` | `3445.728 ops/s` | `+4.58%` | `better` |
| `segment-index-range-scan:boundedScan` | `33.719 us/op` | `17.763 us/op` | `-47.32%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1982.075 us/op` | `1283.349 us/op` | `-35.25%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3970.413 us/op` | `2588.398 us/op` | `-34.81%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `334.174 us/op` | `196.260 us/op` | `-41.27%` | `worse` |
