# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `3160723.924 ops/s` | `5963793.184 ops/s` | `+88.68%` | `better` |
| `segment-index-get-live:getMissSync` | `3752144.082 ops/s` | `5523264.592 ops/s` | `+47.20%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `375252.796 ops/s` | `377147.877 ops/s` | `+0.51%` | `neutral` |
| `segment-index-get-multisegment-cold:getMissSync` | `2705741.488 ops/s` | `5558674.321 ops/s` | `+105.44%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `2438608.774 ops/s` | `4282159.570 ops/s` | `+75.60%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `2645305.138 ops/s` | `5383031.484 ops/s` | `+103.49%` | `better` |
| `segment-index-get-persisted:getHitSync` | `2522058.833 ops/s` | `4397387.939 ops/s` | `+74.36%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2691128.502 ops/s` | `5776583.709 ops/s` | `+114.65%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2561711.692 ops/s` | `5179821.777 ops/s` | `+102.20%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1390436.143 ops/s` | `2706235.524 ops/s` | `+94.63%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `87.916 ms/op` | `236.652 ms/op` | `+169.18%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `105.038 ms/op` | `249.424 ms/op` | `+137.46%` | `better` |
| `segment-index-lifecycle:openExisting` | `85.361 ms/op` | `231.888 ms/op` | `+171.65%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `619011.652 ops/s` | `697434.683 ops/s` | `+12.67%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `318035.961 ops/s` | `375692.401 ops/s` | `+18.13%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `300975.691 ops/s` | `321742.282 ops/s` | `+6.90%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1019920.516 ops/s` | `1341386.781 ops/s` | `+31.52%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `970439.836 ops/s` | `1297985.076 ops/s` | `+33.75%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `49480.681 ops/s` | `43401.704 ops/s` | `-12.29%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `3272.581 ops/s` | `4597.565 ops/s` | `+40.49%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `3454.802 ops/s` | `4333.052 ops/s` | `+25.42%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `2203.810 ops/s` | `3378.461 ops/s` | `+53.30%` | `better` |
| `segment-index-persisted-mutation:putSync` | `2185.774 ops/s` | `3161.466 ops/s` | `+44.64%` | `better` |
| `segment-index-range-scan:boundedScan` | `18.437 us/op` | `22.913 us/op` | `+24.27%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1471.328 us/op` | `1584.737 us/op` | `+7.71%` | `better` |
| `segment-index-range-scan:sequentialRead` | `2714.834 us/op` | `3041.176 us/op` | `+12.02%` | `better` |
| `segment-merge-sequential:mergeSequential` | `227.972 us/op` | `281.006 us/op` | `+23.26%` | `better` |
