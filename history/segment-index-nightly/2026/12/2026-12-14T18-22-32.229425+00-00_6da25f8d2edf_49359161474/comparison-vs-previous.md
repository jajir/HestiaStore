# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `5760321.600 ops/s` | `4897823.690 ops/s` | `-14.97%` | `worse` |
| `segment-index-get-live:getMissSync` | `5529979.007 ops/s` | `4588756.724 ops/s` | `-17.02%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `351380.503 ops/s` | `274137.961 ops/s` | `-21.98%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `5032890.444 ops/s` | `4284445.156 ops/s` | `-14.87%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `4301136.830 ops/s` | `3415452.898 ops/s` | `-20.59%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `5027025.527 ops/s` | `4515303.959 ops/s` | `-10.18%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `3934821.479 ops/s` | `3380092.842 ops/s` | `-14.10%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `5544632.098 ops/s` | `4263631.982 ops/s` | `-23.10%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `5397592.142 ops/s` | `3972019.508 ops/s` | `-26.41%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2588994.130 ops/s` | `2194534.111 ops/s` | `-15.24%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `232.972 ms/op` | `246.967 ms/op` | `+6.01%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `253.269 ms/op` | `265.295 ms/op` | `+4.75%` | `better` |
| `segment-index-lifecycle:openExisting` | `232.609 ms/op` | `246.888 ms/op` | `+6.14%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `685043.985 ops/s` | `549461.206 ops/s` | `-19.79%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `360129.515 ops/s` | `256317.056 ops/s` | `-28.83%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `324914.470 ops/s` | `293144.150 ops/s` | `-9.78%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1382161.072 ops/s` | `1170880.059 ops/s` | `-15.29%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1338253.343 ops/s` | `1135531.206 ops/s` | `-15.15%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `43907.729 ops/s` | `35348.853 ops/s` | `-19.49%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `6971.918 ops/s` | `7606.612 ops/s` | `+9.10%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `6910.843 ops/s` | `7728.680 ops/s` | `+11.83%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `2725.134 ops/s` | `3507.584 ops/s` | `+28.71%` | `better` |
| `segment-index-persisted-mutation:putSync` | `2403.174 ops/s` | `3424.758 ops/s` | `+42.51%` | `better` |
| `segment-index-range-scan:boundedScan` | `23.738 us/op` | `28.713 us/op` | `+20.96%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1604.897 us/op` | `2013.148 us/op` | `+25.44%` | `better` |
| `segment-index-range-scan:sequentialRead` | `3113.843 us/op` | `3883.269 us/op` | `+24.71%` | `better` |
| `segment-merge-sequential:mergeSequential` | `281.157 us/op` | `333.934 us/op` | `+18.77%` | `better` |
