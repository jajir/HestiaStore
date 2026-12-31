# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `4630191.548 ops/s` | `4242644.597 ops/s` | `-8.37%` | `worse` |
| `segment-index-get-live:getMissSync` | `4459334.889 ops/s` | `4035023.659 ops/s` | `-9.52%` | `worse` |
| `segment-index-get-multisegment-cold:getHitSync` | `264136.720 ops/s` | `265466.489 ops/s` | `+0.50%` | `neutral` |
| `segment-index-get-multisegment-cold:getMissSync` | `4325531.743 ops/s` | `4419296.048 ops/s` | `+2.17%` | `neutral` |
| `segment-index-get-multisegment-hot:getHitSync` | `3595266.618 ops/s` | `3534617.818 ops/s` | `-1.69%` | `neutral` |
| `segment-index-get-multisegment-hot:getMissSync` | `4403411.080 ops/s` | `4025234.969 ops/s` | `-8.59%` | `worse` |
| `segment-index-get-persisted:getHitSync` | `3133139.613 ops/s` | `3216867.540 ops/s` | `+2.67%` | `neutral` |
| `segment-index-get-persisted:getMissSync` | `4649480.931 ops/s` | `4451491.823 ops/s` | `-4.26%` | `warning` |
| `segment-index-hot-route-put:putHotRoute` | `4222676.703 ops/s` | `3641214.124 ops/s` | `-13.77%` | `worse` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2126403.772 ops/s` | `2062070.055 ops/s` | `-3.03%` | `warning` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `254.279 ms/op` | `304.151 ms/op` | `+19.61%` | `better` |
| `segment-index-lifecycle:openAndCompact` | `269.155 ms/op` | `315.309 ms/op` | `+17.15%` | `better` |
| `segment-index-lifecycle:openExisting` | `250.220 ms/op` | `297.089 ms/op` | `+18.73%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `548725.822 ops/s` | `568774.546 ops/s` | `+3.65%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `264185.435 ops/s` | `277521.104 ops/s` | `+5.05%` | `better` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `284540.386 ops/s` | `291253.442 ops/s` | `+2.36%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1133939.255 ops/s` | `1040103.239 ops/s` | `-8.28%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1098226.870 ops/s` | `1003096.054 ops/s` | `-8.66%` | `worse` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `35712.385 ops/s` | `37007.185 ops/s` | `+3.63%` | `better` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `7742.666 ops/s` | `9808.859 ops/s` | `+26.69%` | `better` |
| `segment-index-persisted-mutation-concurrent:putSync` | `7633.888 ops/s` | `9482.244 ops/s` | `+24.21%` | `better` |
| `segment-index-persisted-mutation:deleteSync` | `3575.128 ops/s` | `4550.849 ops/s` | `+27.29%` | `better` |
| `segment-index-persisted-mutation:putSync` | `3441.626 ops/s` | `4332.714 ops/s` | `+25.89%` | `better` |
| `segment-index-range-scan:boundedScan` | `30.512 us/op` | `28.917 us/op` | `-5.23%` | `warning` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2028.793 us/op` | `2136.474 us/op` | `+5.31%` | `better` |
| `segment-index-range-scan:sequentialRead` | `3916.702 us/op` | `4036.043 us/op` | `+3.05%` | `better` |
| `segment-merge-sequential:mergeSequential` | `335.269 us/op` | `360.715 us/op` | `+7.59%` | `better` |
