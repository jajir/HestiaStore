# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `2606123.786 ops/s` | `3247969.527 ops/s` | `+24.63%` | `better` |
| `segment-index-get-live:getMissSync` | `2417985.683 ops/s` | `2595401.025 ops/s` | `+7.34%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `302588.462 ops/s` | `339270.269 ops/s` | `+12.12%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `2393634.879 ops/s` | `3310697.067 ops/s` | `+38.31%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `2021993.813 ops/s` | `2077765.466 ops/s` | `+2.76%` | `neutral` |
| `segment-index-get-multisegment-hot:getMissSync` | `2378276.085 ops/s` | `2208169.430 ops/s` | `-7.15%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `1904364.141 ops/s` | `1811445.610 ops/s` | `-4.88%` | `warning` |
| `segment-index-get-persisted:getMissSync` | `2336105.922 ops/s` | `2509570.349 ops/s` | `+7.43%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2522470.545 ops/s` | `2920148.833 ops/s` | `+15.77%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1212285.227 ops/s` | `1297054.205 ops/s` | `+6.99%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `131.826 ms/op` | `108.896 ms/op` | `-17.39%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `148.038 ms/op` | `123.080 ms/op` | `-16.86%` | `worse` |
| `segment-index-lifecycle:openExisting` | `129.206 ms/op` | `105.677 ms/op` | `-18.21%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `478805.238 ops/s` | `534984.923 ops/s` | `+11.73%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `213006.616 ops/s` | `251231.343 ops/s` | `+17.95%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `265798.622 ops/s` | `283753.579 ops/s` | `+6.76%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `915635.859 ops/s` | `1036433.199 ops/s` | `+13.19%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `877631.135 ops/s` | `994881.351 ops/s` | `+13.36%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `38004.724 ops/s` | `41551.847 ops/s` | `+9.33%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `5371.124 ops/s` | `6699.073 ops/s` | `+24.72%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `5505.852 ops/s` | `6767.409 ops/s` | `+22.91%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `2460.632 ops/s` | `3036.201 ops/s` | `+23.39%` | `better` |
| `segment-index-persisted-mutation:putSync` | `2417.410 ops/s` | `2525.719 ops/s` | `+4.48%` | `better` |
| `segment-index-range-scan:boundedScan` | `23.331 us/op` | `20.759 us/op` | `-11.02%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1818.388 us/op` | `1613.686 us/op` | `-11.26%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3584.775 us/op` | `3206.318 us/op` | `-10.56%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `318.235 us/op` | `269.619 us/op` | `-15.28%` | `worse` |
