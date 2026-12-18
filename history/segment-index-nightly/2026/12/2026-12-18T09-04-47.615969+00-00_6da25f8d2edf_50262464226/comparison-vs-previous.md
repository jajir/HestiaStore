# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `5316427.786 ops/s` | `2791209.041 ops/s` | `-47.50%` | `worse` |
| `segment-index-get-live:getMissSync` | `5562825.145 ops/s` | `2766772.641 ops/s` | `-50.26%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `359445.148 ops/s` | `391512.034 ops/s` | `+8.92%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `5535488.365 ops/s` | `2990001.016 ops/s` | `-45.98%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `4369084.115 ops/s` | `2259610.982 ops/s` | `-48.28%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `5149065.590 ops/s` | `2541415.559 ops/s` | `-50.64%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `3924945.672 ops/s` | `2180474.501 ops/s` | `-44.45%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `5601453.186 ops/s` | `2683197.825 ops/s` | `-52.10%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `5056021.542 ops/s` | `2540528.355 ops/s` | `-49.75%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2647019.274 ops/s` | `1459168.241 ops/s` | `-44.88%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `232.880 ms/op` | `91.866 ms/op` | `-60.55%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `248.545 ms/op` | `106.237 ms/op` | `-57.26%` | `worse` |
| `segment-index-lifecycle:openExisting` | `232.211 ms/op` | `90.757 ms/op` | `-60.92%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `662177.883 ops/s` | `584086.861 ops/s` | `-11.79%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `338934.506 ops/s` | `285196.261 ops/s` | `-15.86%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `323243.376 ops/s` | `298890.600 ops/s` | `-7.53%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1585903.020 ops/s` | `962741.768 ops/s` | `-39.29%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1544700.736 ops/s` | `912788.319 ops/s` | `-40.91%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `41202.284 ops/s` | `49953.449 ops/s` | `+21.24%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `5850.316 ops/s` | `12839.819 ops/s` | `+119.47%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `8719.778 ops/s` | `14003.157 ops/s` | `+60.59%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `4161.137 ops/s` | `6387.884 ops/s` | `+53.51%` | `better` |
| `segment-index-persisted-mutation:putSync` | `3703.001 ops/s` | `5931.740 ops/s` | `+60.19%` | `better` |
| `segment-index-range-scan:boundedScan` | `22.799 us/op` | `17.072 us/op` | `-25.12%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1567.547 us/op` | `1348.272 us/op` | `-13.99%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `2925.349 us/op` | `2556.496 us/op` | `-12.61%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `279.241 us/op` | `243.601 us/op` | `-12.76%` | `worse` |
