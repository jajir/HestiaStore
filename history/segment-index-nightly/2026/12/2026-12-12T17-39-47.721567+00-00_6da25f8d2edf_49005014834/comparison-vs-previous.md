# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `3110844.906 ops/s` | `2958716.211 ops/s` | `-4.89%` | `warning` |
| `segment-index-get-live:getMissSync` | `2855880.916 ops/s` | `2548919.594 ops/s` | `-10.75%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `263908.824 ops/s` | `275732.564 ops/s` | `+4.48%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `3009576.888 ops/s` | `2609379.715 ops/s` | `-13.30%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `2363343.773 ops/s` | `1922753.607 ops/s` | `-18.64%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `2766232.122 ops/s` | `2859676.227 ops/s` | `+3.38%` | `better` |
| `segment-index-get-persisted:getHitSync` | `2290965.354 ops/s` | `1873758.434 ops/s` | `-18.21%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `2876149.570 ops/s` | `2359179.325 ops/s` | `-17.97%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `2892769.189 ops/s` | `2281819.595 ops/s` | `-21.12%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1404832.010 ops/s` | `1310423.904 ops/s` | `-6.72%` | `warning` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `129.868 ms/op` | `132.159 ms/op` | `+1.76%` | `neutral` |
| `segment-index-lifecycle:openAndCompact` | `149.688 ms/op` | `147.454 ms/op` | `-1.49%` | `neutral` |
| `segment-index-lifecycle:openExisting` | `127.101 ms/op` | `128.349 ms/op` | `+0.98%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `448371.997 ops/s` | `470942.644 ops/s` | `+5.03%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `205933.041 ops/s` | `208576.628 ops/s` | `+1.28%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `242438.956 ops/s` | `262366.016 ops/s` | `+8.22%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `806061.539 ops/s` | `857912.554 ops/s` | `+6.43%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `768709.623 ops/s` | `819905.995 ops/s` | `+6.66%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `37351.916 ops/s` | `38006.559 ops/s` | `+1.75%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `9069.461 ops/s` | `5576.281 ops/s` | `-38.52%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `9437.058 ops/s` | `5702.520 ops/s` | `-39.57%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `3737.899 ops/s` | `2603.625 ops/s` | `-30.35%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `3411.891 ops/s` | `2588.575 ops/s` | `-24.13%` | `worse` |
| `segment-index-range-scan:boundedScan` | `28.037 us/op` | `25.120 us/op` | `-10.40%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2021.651 us/op` | `1986.502 us/op` | `-1.74%` | `neutral` |
| `segment-index-range-scan:sequentialRead` | `3950.605 us/op` | `3950.513 us/op` | `-0.00%` | `neutral` |
| `segment-merge-sequential:mergeSequential` | `337.295 us/op` | `312.681 us/op` | `-7.30%` | `worse` |
