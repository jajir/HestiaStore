# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `3247969.527 ops/s` | `3148657.403 ops/s` | `-3.06%` | `warning` |
| `segment-index-get-live:getMissSync` | `2595401.025 ops/s` | `2902115.872 ops/s` | `+11.82%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `339270.269 ops/s` | `306224.517 ops/s` | `-9.74%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `3310697.067 ops/s` | `3186414.430 ops/s` | `-3.75%` | `warning` |
| `segment-index-get-multisegment-hot:getHitSync` | `2077765.466 ops/s` | `2110368.689 ops/s` | `+1.57%` | `neutral` |
| `segment-index-get-multisegment-hot:getMissSync` | `2208169.430 ops/s` | `2674314.456 ops/s` | `+21.11%` | `better` |
| `segment-index-get-persisted:getHitSync` | `1811445.610 ops/s` | `2005878.485 ops/s` | `+10.73%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2509570.349 ops/s` | `2793749.502 ops/s` | `+11.32%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2920148.833 ops/s` | `2471906.160 ops/s` | `-15.35%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1297054.205 ops/s` | `1428990.241 ops/s` | `+10.17%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `108.896 ms/op` | `130.186 ms/op` | `+19.55%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `123.080 ms/op` | `143.184 ms/op` | `+16.33%` | `better` |
| `segment-index-lifecycle:openExisting` | `105.677 ms/op` | `124.425 ms/op` | `+17.74%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `534984.923 ops/s` | `486518.709 ops/s` | `-9.06%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `251231.343 ops/s` | `224952.001 ops/s` | `-10.46%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `283753.579 ops/s` | `261566.707 ops/s` | `-7.82%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1036433.199 ops/s` | `830646.991 ops/s` | `-19.86%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `994881.351 ops/s` | `789188.099 ops/s` | `-20.68%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `41551.847 ops/s` | `41458.892 ops/s` | `-0.22%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `6699.073 ops/s` | `6027.257 ops/s` | `-10.03%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `6767.409 ops/s` | `6010.853 ops/s` | `-11.18%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `3036.201 ops/s` | `2681.874 ops/s` | `-11.67%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `2525.719 ops/s` | `2664.745 ops/s` | `+5.50%` | `better` |
| `segment-index-range-scan:boundedScan` | `20.759 us/op` | `25.987 us/op` | `+25.18%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1613.686 us/op` | `1857.213 us/op` | `+15.09%` | `better` |
| `segment-index-range-scan:sequentialRead` | `3206.318 us/op` | `3475.552 us/op` | `+8.40%` | `better` |
| `segment-merge-sequential:mergeSequential` | `269.619 us/op` | `308.820 us/op` | `+14.54%` | `better` |
