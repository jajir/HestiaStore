# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `2791209.041 ops/s` | `5387687.776 ops/s` | `+93.02%` | `better` |
| `segment-index-get-live:getMissSync` | `2766772.641 ops/s` | `5508310.398 ops/s` | `+99.09%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `391512.034 ops/s` | `360428.593 ops/s` | `-7.94%` | `worse` |
| `segment-index-get-multisegment-cold:getMissSync` | `2990001.016 ops/s` | `4982724.136 ops/s` | `+66.65%` | `better` |
| `segment-index-get-multisegment-hot:getHitSync` | `2259610.982 ops/s` | `4272075.377 ops/s` | `+89.06%` | `better` |
| `segment-index-get-multisegment-hot:getMissSync` | `2541415.559 ops/s` | `5762625.303 ops/s` | `+126.75%` | `better` |
| `segment-index-get-persisted:getHitSync` | `2180474.501 ops/s` | `4247014.919 ops/s` | `+94.77%` | `better` |
| `segment-index-get-persisted:getMissSync` | `2683197.825 ops/s` | `5659205.265 ops/s` | `+110.91%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `2540528.355 ops/s` | `4935495.417 ops/s` | `+94.27%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `1459168.241 ops/s` | `2656021.602 ops/s` | `+82.02%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `91.866 ms/op` | `233.565 ms/op` | `+154.24%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `106.237 ms/op` | `248.292 ms/op` | `+133.72%` | `better` |
| `segment-index-lifecycle:openExisting` | `90.757 ms/op` | `232.704 ms/op` | `+156.40%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `584086.861 ops/s` | `696394.159 ops/s` | `+19.23%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `285196.261 ops/s` | `371845.811 ops/s` | `+30.38%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `298890.600 ops/s` | `324548.348 ops/s` | `+8.58%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `962741.768 ops/s` | `1559114.275 ops/s` | `+61.95%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `912788.319 ops/s` | `1515910.737 ops/s` | `+66.07%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `49953.449 ops/s` | `43203.539 ops/s` | `-13.51%` | `worse` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `12839.819 ops/s` | `8054.890 ops/s` | `-37.27%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `14003.157 ops/s` | `9367.061 ops/s` | `-33.11%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `6387.884 ops/s` | `4385.228 ops/s` | `-31.35%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `5931.740 ops/s` | `4129.264 ops/s` | `-30.39%` | `worse` |
| `segment-index-range-scan:boundedScan` | `17.072 us/op` | `22.375 us/op` | `+31.06%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `1348.272 us/op` | `1583.981 us/op` | `+17.48%` | `better` |
| `segment-index-range-scan:sequentialRead` | `2556.496 us/op` | `3007.545 us/op` | `+17.64%` | `better` |
| `segment-merge-sequential:mergeSequential` | `243.601 us/op` | `280.840 us/op` | `+15.29%` | `better` |
