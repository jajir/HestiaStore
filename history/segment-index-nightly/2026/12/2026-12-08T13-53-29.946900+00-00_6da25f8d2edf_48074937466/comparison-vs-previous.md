# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `4451031.846 ops/s` | `5661056.930 ops/s` | `+27.19%` | `better` |
| `segment-index-get-live:getMissSync` | `4729855.016 ops/s` | `5557760.093 ops/s` | `+17.50%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `271050.664 ops/s` | `335853.439 ops/s` | `+23.91%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `4128334.464 ops/s` | `5234966.799 ops/s` | `+26.81%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `3542954.467 ops/s` | `3929518.511 ops/s` | `+10.91%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `4129762.562 ops/s` | `5356044.514 ops/s` | `+29.69%` | `better` |
| `segment-index-get-persisted:getHitSync` | `3178602.986 ops/s` | `3966208.487 ops/s` | `+24.78%` | `better` |
| `segment-index-get-persisted:getMissSync` | `4464613.825 ops/s` | `4666213.904 ops/s` | `+4.52%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `4069648.597 ops/s` | `5369715.033 ops/s` | `+31.95%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2202503.323 ops/s` | `2828315.686 ops/s` | `+28.41%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `252.317 ms/op` | `242.430 ms/op` | `-3.92%` | `warning` |
| `segment-index-lifecycle:openAndCompact` | `270.184 ms/op` | `257.722 ms/op` | `-4.61%` | `warning` |
| `segment-index-lifecycle:openExisting` | `247.307 ms/op` | `233.066 ms/op` | `-5.76%` | `warning` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `548743.968 ops/s` | `687408.984 ops/s` | `+25.27%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `262638.764 ops/s` | `366218.890 ops/s` | `+39.44%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `286105.204 ops/s` | `321190.094 ops/s` | `+12.26%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1149968.015 ops/s` | `1373951.281 ops/s` | `+19.48%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1115418.890 ops/s` | `1330656.532 ops/s` | `+19.30%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `34549.125 ops/s` | `43294.748 ops/s` | `+25.31%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7380.139 ops/s` | `7580.142 ops/s` | `+2.71%` | `neutral` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7460.922 ops/s` | `6434.263 ops/s` | `-13.76%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `3412.170 ops/s` | `3730.860 ops/s` | `+9.34%` | `better` |
| `segment-index-persisted-mutation:putSync` | `3271.802 ops/s` | `4023.735 ops/s` | `+22.98%` | `better` |
| `segment-index-range-scan:boundedScan` | `32.228 us/op` | `23.495 us/op` | `-27.10%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2011.918 us/op` | `1606.120 us/op` | `-20.17%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3872.237 us/op` | `3305.322 us/op` | `-14.64%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `335.361 us/op` | `287.829 us/op` | `-14.17%` | `worse` |
