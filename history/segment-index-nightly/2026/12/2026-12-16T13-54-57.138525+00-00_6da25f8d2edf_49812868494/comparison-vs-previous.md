# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `5621247.901 ops/s` | `2905193.961 ops/s` | `-48.32%` | `worse` |
| `segment-index-get-live:getMissSync` | `6102906.061 ops/s` | `2858579.353 ops/s` | `-53.16%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `359113.748 ops/s` | `371384.734 ops/s` | `+3.42%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `5806350.187 ops/s` | `2982946.572 ops/s` | `-48.63%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `4103640.631 ops/s` | `2267544.970 ops/s` | `-44.74%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `5774573.918 ops/s` | `2573623.855 ops/s` | `-55.43%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `4164872.321 ops/s` | `2132400.095 ops/s` | `-48.80%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `5803495.998 ops/s` | `2683514.479 ops/s` | `-53.76%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `5245143.707 ops/s` | `2947102.050 ops/s` | `-43.81%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2743626.316 ops/s` | `1468193.437 ops/s` | `-46.49%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `233.900 ms/op` | `93.199 ms/op` | `-60.15%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `250.298 ms/op` | `106.569 ms/op` | `-57.42%` | `worse` |
| `segment-index-lifecycle:openExisting` | `233.423 ms/op` | `91.781 ms/op` | `-60.68%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `706255.734 ops/s` | `583318.249 ops/s` | `-17.41%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `380445.289 ops/s` | `285775.955 ops/s` | `-24.88%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `325810.445 ops/s` | `297542.294 ops/s` | `-8.68%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1506141.143 ops/s` | `999124.351 ops/s` | `-33.66%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1464461.249 ops/s` | `949801.871 ops/s` | `-35.14%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `41679.895 ops/s` | `49322.479 ops/s` | `+18.34%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `6424.996 ops/s` | `12325.773 ops/s` | `+91.84%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `6730.625 ops/s` | `14131.623 ops/s` | `+109.96%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `3499.197 ops/s` | `6308.603 ops/s` | `+80.29%` | `better` |
| `segment-index-persisted-mutation:putSync` | `3832.753 ops/s` | `5781.091 ops/s` | `+50.83%` | `better` |
| `segment-index-range-scan:boundedScan` | `24.341 us/op` | `16.171 us/op` | `-33.56%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1629.100 us/op` | `1318.754 us/op` | `-19.05%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3159.600 us/op` | `2682.303 us/op` | `-15.11%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `282.856 us/op` | `243.435 us/op` | `-13.94%` | `worse` |
