# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `2905193.961 ops/s` | `5316427.786 ops/s` | `+83.00%` | `better` |
| `segment-index-get-live:getMissSync` | `2858579.353 ops/s` | `5562825.145 ops/s` | `+94.60%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `371384.734 ops/s` | `359445.148 ops/s` | `-3.21%` | `warning` |
| `segment-index-get-multisegment-cold:getMissSync` | `2982946.572 ops/s` | `5535488.365 ops/s` | `+85.57%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `2267544.970 ops/s` | `4369084.115 ops/s` | `+92.68%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `2573623.855 ops/s` | `5149065.590 ops/s` | `+100.07%` | `better` |
| `segment-index-get-persisted:getHitSync` | `2132400.095 ops/s` | `3924945.672 ops/s` | `+84.06%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2683514.479 ops/s` | `5601453.186 ops/s` | `+108.74%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2947102.050 ops/s` | `5056021.542 ops/s` | `+71.56%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1468193.437 ops/s` | `2647019.274 ops/s` | `+80.29%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `93.199 ms/op` | `232.880 ms/op` | `+149.87%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `106.569 ms/op` | `248.545 ms/op` | `+133.22%` | `better` |
| `segment-index-lifecycle:openExisting` | `91.781 ms/op` | `232.211 ms/op` | `+153.01%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `583318.249 ops/s` | `662177.883 ops/s` | `+13.52%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `285775.955 ops/s` | `338934.506 ops/s` | `+18.60%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `297542.294 ops/s` | `323243.376 ops/s` | `+8.64%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `999124.351 ops/s` | `1585903.020 ops/s` | `+58.73%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `949801.871 ops/s` | `1544700.736 ops/s` | `+62.63%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `49322.479 ops/s` | `41202.284 ops/s` | `-16.46%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `12325.773 ops/s` | `5850.316 ops/s` | `-52.54%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `14131.623 ops/s` | `8719.778 ops/s` | `-38.30%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `6308.603 ops/s` | `4161.137 ops/s` | `-34.04%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `5781.091 ops/s` | `3703.001 ops/s` | `-35.95%` | `worse` |
| `segment-index-range-scan:boundedScan` | `16.171 us/op` | `22.799 us/op` | `+40.99%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1318.754 us/op` | `1567.547 us/op` | `+18.87%` | `better` |
| `segment-index-range-scan:sequentialRead` | `2682.303 us/op` | `2925.349 us/op` | `+9.06%` | `better` |
| `segment-merge-sequential:mergeSequential` | `243.435 us/op` | `279.241 us/op` | `+14.71%` | `better` |
