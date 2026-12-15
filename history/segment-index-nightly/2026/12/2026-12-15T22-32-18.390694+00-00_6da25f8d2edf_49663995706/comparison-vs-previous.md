# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `4897823.690 ops/s` | `5621247.901 ops/s` | `+14.77%` | `better` |
| `segment-index-get-live:getMissSync` | `4588756.724 ops/s` | `6102906.061 ops/s` | `+33.00%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `274137.961 ops/s` | `359113.748 ops/s` | `+31.00%` | `better` |
| `segment-index-get-multisegment-cold:getMissSync` | `4284445.156 ops/s` | `5806350.187 ops/s` | `+35.52%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `3415452.898 ops/s` | `4103640.631 ops/s` | `+20.15%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `4515303.959 ops/s` | `5774573.918 ops/s` | `+27.89%` | `better` |
| `segment-index-get-persisted:getHitSync` | `3380092.842 ops/s` | `4164872.321 ops/s` | `+23.22%` | `better` |
| `segment-index-get-persisted:getMissSync` | `4263631.982 ops/s` | `5803495.998 ops/s` | `+36.12%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `3972019.508 ops/s` | `5245143.707 ops/s` | `+32.05%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2194534.111 ops/s` | `2743626.316 ops/s` | `+25.02%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `246.967 ms/op` | `233.900 ms/op` | `-5.29%` | `warning` |
| `segment-index-lifecycle:openAndCompact` | `265.295 ms/op` | `250.298 ms/op` | `-5.65%` | `warning` |
| `segment-index-lifecycle:openExisting` | `246.888 ms/op` | `233.423 ms/op` | `-5.45%` | `warning` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `549461.206 ops/s` | `706255.734 ops/s` | `+28.54%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `256317.056 ops/s` | `380445.289 ops/s` | `+48.43%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `293144.150 ops/s` | `325810.445 ops/s` | `+11.14%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1170880.059 ops/s` | `1506141.143 ops/s` | `+28.63%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1135531.206 ops/s` | `1464461.249 ops/s` | `+28.97%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `35348.853 ops/s` | `41679.895 ops/s` | `+17.91%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7606.612 ops/s` | `6424.996 ops/s` | `-15.53%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7728.680 ops/s` | `6730.625 ops/s` | `-12.91%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `3507.584 ops/s` | `3499.197 ops/s` | `-0.24%` | `neutral` |
| `segment-index-persisted-mutation:putSync` | `3424.758 ops/s` | `3832.753 ops/s` | `+11.91%` | `better` |
| `segment-index-range-scan:boundedScan` | `28.713 us/op` | `24.341 us/op` | `-15.23%` | `worse` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2013.148 us/op` | `1629.100 us/op` | `-19.08%` | `worse` |
| `segment-index-range-scan:sequentialRead` | `3883.269 us/op` | `3159.600 us/op` | `-18.64%` | `worse` |
| `segment-merge-sequential:mergeSequential` | `333.934 us/op` | `282.856 us/op` | `-15.30%` | `worse` |
