# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `5963793.184 ops/s` | `6080262.490 ops/s` | `+1.95%` | `neutral` |
| `segment-index-get-live:getMissSync` | `5523264.592 ops/s` | `4905969.140 ops/s` | `-11.18%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `377147.877 ops/s` | `346647.446 ops/s` | `-8.09%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `5558674.321 ops/s` | `6600041.712 ops/s` | `+18.73%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `4282159.570 ops/s` | `4100336.254 ops/s` | `-4.25%` | `warning` |
| `segment-index-get-multisegment-hot:getMissSync` | `5383031.484 ops/s` | `5307055.276 ops/s` | `-1.41%` | `neutral` |
| `segment-index-get-persisted:getHitSync` | `4397387.939 ops/s` | `4165572.964 ops/s` | `-5.27%` | `warning` |
| `segment-index-get-persisted:getMissSync` | `5776583.709 ops/s` | `5837359.774 ops/s` | `+1.05%` | `neutral` |
| `segment-index-hot-route-put:putHotRoute` | `5179821.777 ops/s` | `5346336.793 ops/s` | `+3.21%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2706235.524 ops/s` | `2716676.267 ops/s` | `+0.39%` | `neutral` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `236.652 ms/op` | `236.021 ms/op` | `-0.27%` | `neutral` |
| `segment-index-lifecycle:openAndCompact` | `249.424 ms/op` | `250.647 ms/op` | `+0.49%` | `neutral` |
| `segment-index-lifecycle:openExisting` | `231.888 ms/op` | `233.395 ms/op` | `+0.65%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `697434.683 ops/s` | `709432.813 ops/s` | `+1.72%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `375692.401 ops/s` | `389559.828 ops/s` | `+3.69%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `321742.282 ops/s` | `319872.984 ops/s` | `-0.58%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1341386.781 ops/s` | `1374417.414 ops/s` | `+2.46%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1297985.076 ops/s` | `1331443.033 ops/s` | `+2.58%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `43401.704 ops/s` | `42974.381 ops/s` | `-0.98%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `4597.565 ops/s` | `5752.719 ops/s` | `+25.13%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `4333.052 ops/s` | `6909.733 ops/s` | `+59.47%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `3378.461 ops/s` | `1965.033 ops/s` | `-41.84%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `3161.466 ops/s` | `3022.954 ops/s` | `-4.38%` | `warning` |
| `segment-index-range-scan:boundedScan` | `22.913 us/op` | `24.111 us/op` | `+5.23%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1584.737 us/op` | `1574.962 us/op` | `-0.62%` | `neutral` |
| `segment-index-range-scan:sequentialRead` | `3041.176 us/op` | `3044.634 us/op` | `+0.11%` | `neutral` |
| `segment-merge-sequential:mergeSequential` | `281.006 us/op` | `281.360 us/op` | `+0.13%` | `neutral` |
