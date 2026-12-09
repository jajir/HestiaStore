# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `5661056.930 ops/s` | `4786181.936 ops/s` | `-15.45%` | `worse` |
| `segment-index-get-live:getMissSync` | `5557760.093 ops/s` | `4119320.090 ops/s` | `-25.88%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `335853.439 ops/s` | `268282.472 ops/s` | `-20.12%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `5234966.799 ops/s` | `4281186.681 ops/s` | `-18.22%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `3929518.511 ops/s` | `3540140.805 ops/s` | `-9.91%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `5356044.514 ops/s` | `4473051.434 ops/s` | `-16.49%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `3966208.487 ops/s` | `2992506.734 ops/s` | `-24.55%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `4666213.904 ops/s` | `4354496.039 ops/s` | `-6.68%` | `warning` |
| `segment-index-hot-route-put:putHotRoute` | `5369715.033 ops/s` | `3851808.533 ops/s` | `-28.27%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2828315.686 ops/s` | `1997875.276 ops/s` | `-29.36%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `242.430 ms/op` | `255.411 ms/op` | `+5.35%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `257.722 ms/op` | `269.176 ms/op` | `+4.44%` | `better` |
| `segment-index-lifecycle:openExisting` | `233.066 ms/op` | `250.660 ms/op` | `+7.55%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `687408.984 ops/s` | `547888.192 ops/s` | `-20.30%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `366218.890 ops/s` | `263050.274 ops/s` | `-28.17%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `321190.094 ops/s` | `284837.918 ops/s` | `-11.32%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1373951.281 ops/s` | `1137036.105 ops/s` | `-17.24%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1330656.532 ops/s` | `1101918.978 ops/s` | `-17.19%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `43294.748 ops/s` | `35117.127 ops/s` | `-18.89%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7580.142 ops/s` | `7127.049 ops/s` | `-5.98%` | `warning` |
| `segment-index-persisted-mutation-concurrent:putSync` | `6434.263 ops/s` | `7291.771 ops/s` | `+13.33%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `3730.860 ops/s` | `3351.531 ops/s` | `-10.17%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `4023.735 ops/s` | `3294.867 ops/s` | `-18.11%` | `worse` |
| `segment-index-range-scan:boundedScan` | `23.495 us/op` | `33.719 us/op` | `+43.52%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1606.120 us/op` | `1982.075 us/op` | `+23.41%` | `better` |
| `segment-index-range-scan:sequentialRead` | `3305.322 us/op` | `3970.413 us/op` | `+20.12%` | `better` |
| `segment-merge-sequential:mergeSequential` | `287.829 us/op` | `334.174 us/op` | `+16.10%` | `better` |
