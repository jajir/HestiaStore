# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `5387687.776 ops/s` | `2606123.786 ops/s` | `-51.63%` | `worse` |
| `segment-index-get-live:getMissSync` | `5508310.398 ops/s` | `2417985.683 ops/s` | `-56.10%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `360428.593 ops/s` | `302588.462 ops/s` | `-16.05%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `4982724.136 ops/s` | `2393634.879 ops/s` | `-51.96%` | `worse` |
| `segment-index-get-multisegment-hot:getHitSync` | `4272075.377 ops/s` | `2021993.813 ops/s` | `-52.67%` | `worse` |
| `segment-index-get-multisegment-hot:getMissSync` | `5762625.303 ops/s` | `2378276.085 ops/s` | `-58.73%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `4247014.919 ops/s` | `1904364.141 ops/s` | `-55.16%` | `worse` |
| `segment-index-get-persisted:getMissSync` | `5659205.265 ops/s` | `2336105.922 ops/s` | `-58.72%` | `worse` |
| `segment-index-hot-route-put:putHotRoute` | `4935495.417 ops/s` | `2522470.545 ops/s` | `-48.89%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2656021.602 ops/s` | `1212285.227 ops/s` | `-54.36%` | `worse` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `233.565 ms/op` | `131.826 ms/op` | `-43.56%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `248.292 ms/op` | `148.038 ms/op` | `-40.38%` | `worse` |
| `segment-index-lifecycle:openExisting` | `232.704 ms/op` | `129.206 ms/op` | `-44.48%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `696394.159 ops/s` | `478805.238 ops/s` | `-31.25%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `371845.811 ops/s` | `213006.616 ops/s` | `-42.72%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `324548.348 ops/s` | `265798.622 ops/s` | `-18.10%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1559114.275 ops/s` | `915635.859 ops/s` | `-41.27%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1515910.737 ops/s` | `877631.135 ops/s` | `-42.11%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `43203.539 ops/s` | `38004.724 ops/s` | `-12.03%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `8054.890 ops/s` | `5371.124 ops/s` | `-33.32%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `9367.061 ops/s` | `5505.852 ops/s` | `-41.22%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `4385.228 ops/s` | `2460.632 ops/s` | `-43.89%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `4129.264 ops/s` | `2417.410 ops/s` | `-41.46%` | `worse` |
| `segment-index-range-scan:boundedScan` | `22.375 us/op` | `23.331 us/op` | `+4.27%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1583.981 us/op` | `1818.388 us/op` | `+14.80%` | `better` |
| `segment-index-range-scan:sequentialRead` | `3007.545 us/op` | `3584.775 us/op` | `+19.19%` | `better` |
| `segment-merge-sequential:mergeSequential` | `280.840 us/op` | `318.235 us/op` | `+13.32%` | `better` |
