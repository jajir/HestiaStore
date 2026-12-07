# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `6080262.490 ops/s` | `4451031.846 ops/s` | `-26.80%` | `worse` |
| `segment-index-get-live:getMissSync` | `4905969.140 ops/s` | `4729855.016 ops/s` | `-3.59%` | `warning` |
| `segment-index-get-multisegment-cold:getHitSync` | `346647.446 ops/s` | `271050.664 ops/s` | `-21.81%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `6600041.712 ops/s` | `4128334.464 ops/s` | `-37.45%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `4100336.254 ops/s` | `3542954.467 ops/s` | `-13.59%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `5307055.276 ops/s` | `4129762.562 ops/s` | `-22.18%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `4165572.964 ops/s` | `3178602.986 ops/s` | `-23.69%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `5837359.774 ops/s` | `4464613.825 ops/s` | `-23.52%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `5346336.793 ops/s` | `4069648.597 ops/s` | `-23.88%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2716676.267 ops/s` | `2202503.323 ops/s` | `-18.93%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `236.021 ms/op` | `252.317 ms/op` | `+6.90%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `250.647 ms/op` | `270.184 ms/op` | `+7.79%` | `better` |
| `segment-index-lifecycle:openExisting` | `233.395 ms/op` | `247.307 ms/op` | `+5.96%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `709432.813 ops/s` | `548743.968 ops/s` | `-22.65%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `389559.828 ops/s` | `262638.764 ops/s` | `-32.58%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `319872.984 ops/s` | `286105.204 ops/s` | `-10.56%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1374417.414 ops/s` | `1149968.015 ops/s` | `-16.33%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1331443.033 ops/s` | `1115418.890 ops/s` | `-16.22%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `42974.381 ops/s` | `34549.125 ops/s` | `-19.61%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `5752.719 ops/s` | `7380.139 ops/s` | `+28.29%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `6909.733 ops/s` | `7460.922 ops/s` | `+7.98%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `1965.033 ops/s` | `3412.170 ops/s` | `+73.64%` | `better` |
| `segment-index-persisted-mutation:putSync` | `3022.954 ops/s` | `3271.802 ops/s` | `+8.23%` | `better` |
| `segment-index-range-scan:boundedScan` | `24.111 us/op` | `32.228 us/op` | `+33.66%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1574.962 us/op` | `2011.918 us/op` | `+27.74%` | `better` |
| `segment-index-range-scan:sequentialRead` | `3044.634 us/op` | `3872.237 us/op` | `+27.18%` | `better` |
| `segment-merge-sequential:mergeSequential` | `281.360 us/op` | `335.361 us/op` | `+19.19%` | `better` |
