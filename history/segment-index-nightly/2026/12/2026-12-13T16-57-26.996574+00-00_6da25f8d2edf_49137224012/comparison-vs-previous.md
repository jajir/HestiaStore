# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `2958716.211 ops/s` | `5760321.600 ops/s` | `+94.69%` | `better` |
| `segment-index-get-live:getMissSync` | `2548919.594 ops/s` | `5529979.007 ops/s` | `+116.95%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `275732.564 ops/s` | `351380.503 ops/s` | `+27.44%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `2609379.715 ops/s` | `5032890.444 ops/s` | `+92.88%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `1922753.607 ops/s` | `4301136.830 ops/s` | `+123.70%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `2859676.227 ops/s` | `5027025.527 ops/s` | `+75.79%` | `better` |
| `segment-index-get-persisted:getHitSync` | `1873758.434 ops/s` | `3934821.479 ops/s` | `+110.00%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2359179.325 ops/s` | `5544632.098 ops/s` | `+135.02%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2281819.595 ops/s` | `5397592.142 ops/s` | `+136.55%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1310423.904 ops/s` | `2588994.130 ops/s` | `+97.57%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `132.159 ms/op` | `232.972 ms/op` | `+76.28%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `147.454 ms/op` | `253.269 ms/op` | `+71.76%` | `better` |
| `segment-index-lifecycle:openExisting` | `128.349 ms/op` | `232.609 ms/op` | `+81.23%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `470942.644 ops/s` | `685043.985 ops/s` | `+45.46%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `208576.628 ops/s` | `360129.515 ops/s` | `+72.66%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `262366.016 ops/s` | `324914.470 ops/s` | `+23.84%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `857912.554 ops/s` | `1382161.072 ops/s` | `+61.11%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `819905.995 ops/s` | `1338253.343 ops/s` | `+63.22%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `38006.559 ops/s` | `43907.729 ops/s` | `+15.53%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `5576.281 ops/s` | `6971.918 ops/s` | `+25.03%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `5702.520 ops/s` | `6910.843 ops/s` | `+21.19%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `2603.625 ops/s` | `2725.134 ops/s` | `+4.67%` | `better` |
| `segment-index-persisted-mutation:putSync` | `2588.575 ops/s` | `2403.174 ops/s` | `-7.16%` | `worse` |
| `segment-index-range-scan:boundedScan` | `25.120 us/op` | `23.738 us/op` | `-5.50%` | `warning` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1986.502 us/op` | `1604.897 us/op` | `-19.21%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3950.513 us/op` | `3113.843 us/op` | `-21.18%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `312.681 us/op` | `281.157 us/op` | `-10.08%` | `worse` |
