# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `6820716.371 ops/s` | `2484751.916 ops/s` | `-63.57%` | `worse` |
| `segment-index-get-live:getMissSync` | `6356205.694 ops/s` | `2646447.128 ops/s` | `-58.36%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `481532.939 ops/s` | `386468.874 ops/s` | `-19.74%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `5808433.713 ops/s` | `2727961.817 ops/s` | `-53.03%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `5657704.647 ops/s` | `2272803.648 ops/s` | `-59.83%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `7066919.614 ops/s` | `2653195.263 ops/s` | `-62.46%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `5052348.544 ops/s` | `1957001.006 ops/s` | `-61.27%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `6110161.049 ops/s` | `2119672.670 ops/s` | `-65.31%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `5733591.650 ops/s` | `2758026.862 ops/s` | `-51.90%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `3194252.726 ops/s` | `1324110.400 ops/s` | `-58.55%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `207.231 ms/op` | `86.659 ms/op` | `-58.18%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `213.764 ms/op` | `99.287 ms/op` | `-53.55%` | `worse` |
| `segment-index-lifecycle:openExisting` | `201.337 ms/op` | `84.228 ms/op` | `-58.17%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `705624.520 ops/s` | `582446.995 ops/s` | `-17.46%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `422581.967 ops/s` | `292750.005 ops/s` | `-30.72%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `283042.554 ops/s` | `289696.990 ops/s` | `+2.35%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `2049791.437 ops/s` | `1034712.850 ops/s` | `-49.52%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `2000406.013 ops/s` | `987141.161 ops/s` | `-50.65%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `49385.424 ops/s` | `47571.690 ops/s` | `-3.67%` | `warning` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7527.253 ops/s` | `12466.253 ops/s` | `+65.61%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7819.647 ops/s` | `13844.736 ops/s` | `+77.05%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `3632.762 ops/s` | `6319.202 ops/s` | `+73.95%` | `better` |
| `segment-index-persisted-mutation:putSync` | `3504.981 ops/s` | `5902.356 ops/s` | `+68.40%` | `better` |
| `segment-index-range-scan:boundedScan` | `18.600 us/op` | `19.967 us/op` | `+7.35%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1299.096 us/op` | `1319.792 us/op` | `+1.59%` | `neutral` |
| `segment-index-range-scan:sequentialRead` | `2517.285 us/op` | `2597.083 us/op` | `+3.17%` | `better` |
| `segment-merge-sequential:mergeSequential` | `191.620 us/op` | `242.444 us/op` | `+26.52%` | `better` |
