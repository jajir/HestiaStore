# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `6488757.027 ops/s` | `3110844.906 ops/s` | `-52.06%` | `worse` |
| `segment-index-get-live:getMissSync` | `5860880.651 ops/s` | `2855880.916 ops/s` | `-51.27%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `460128.935 ops/s` | `263908.824 ops/s` | `-42.64%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `6261388.238 ops/s` | `3009576.888 ops/s` | `-51.93%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `5054582.799 ops/s` | `2363343.773 ops/s` | `-53.24%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `6049142.300 ops/s` | `2766232.122 ops/s` | `-54.27%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `5641301.597 ops/s` | `2290965.354 ops/s` | `-59.39%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `6625761.766 ops/s` | `2876149.570 ops/s` | `-56.59%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `5465569.887 ops/s` | `2892769.189 ops/s` | `-47.07%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2987243.231 ops/s` | `1404832.010 ops/s` | `-52.97%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `220.314 ms/op` | `129.868 ms/op` | `-41.05%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `234.762 ms/op` | `149.688 ms/op` | `-36.24%` | `worse` |
| `segment-index-lifecycle:openExisting` | `221.050 ms/op` | `127.101 ms/op` | `-42.50%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `645204.888 ops/s` | `448371.997 ops/s` | `-30.51%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `354944.989 ops/s` | `205933.041 ops/s` | `-41.98%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `290259.899 ops/s` | `242438.956 ops/s` | `-16.48%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1022837.390 ops/s` | `806061.539 ops/s` | `-21.19%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `976521.886 ops/s` | `768709.623 ops/s` | `-21.28%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `46315.504 ops/s` | `37351.916 ops/s` | `-19.35%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `8039.425 ops/s` | `9069.461 ops/s` | `+12.81%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7483.828 ops/s` | `9437.058 ops/s` | `+26.10%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `3367.778 ops/s` | `3737.899 ops/s` | `+10.99%` | `better` |
| `segment-index-persisted-mutation:putSync` | `3445.728 ops/s` | `3411.891 ops/s` | `-0.98%` | `neutral` |
| `segment-index-range-scan:boundedScan` | `17.763 us/op` | `28.037 us/op` | `+57.84%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1283.349 us/op` | `2021.651 us/op` | `+57.53%` | `better` |
| `segment-index-range-scan:sequentialRead` | `2588.398 us/op` | `3950.605 us/op` | `+52.63%` | `better` |
| `segment-merge-sequential:mergeSequential` | `196.260 us/op` | `337.295 us/op` | `+71.86%` | `better` |
