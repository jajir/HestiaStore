# Benchmark Comparison

- Profile: `segment-index-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `segment-index-get-live:getHitSync` | `4242644.597 ops/s` | `5014735.390 ops/s` | `+18.20%` | `better` |
| `segment-index-get-live:getMissSync` | `4035023.659 ops/s` | `4391162.439 ops/s` | `+8.83%` | `better` |
| `segment-index-get-multisegment-cold:getHitSync` | `265466.489 ops/s` | `270548.225 ops/s` | `+1.91%` | `neutral` |
| `segment-index-get-multisegment-cold:getMissSync` | `4419296.048 ops/s` | `4283710.550 ops/s` | `-3.07%` | `warning` |
| `segment-index-get-multisegment-hot:getHitSync` | `3534617.818 ops/s` | `3380159.082 ops/s` | `-4.37%` | `warning` |
| `segment-index-get-multisegment-hot:getMissSync` | `4025234.969 ops/s` | `4611135.285 ops/s` | `+14.56%` | `better` |
| `segment-index-get-persisted:getHitSync` | `3216867.540 ops/s` | `3155829.397 ops/s` | `-1.90%` | `neutral` |
| `segment-index-get-persisted:getMissSync` | `4451491.823 ops/s` | `4885310.570 ops/s` | `+9.75%` | `better` |
| `segment-index-hot-route-put:putHotRoute` | `3641214.124 ops/s` | `4113203.124 ops/s` | `+12.96%` | `better` |
| `segment-index-hot-route-put:putThenGetHotRoute` | `2062070.055 ops/s` | `2345445.428 ops/s` | `+13.74%` | `better` |
| `segment-index-lifecycle:openAndCheckAndRepairConsistency` | `304.151 ms/op` | `251.071 ms/op` | `-17.45%` | `worse` |
| `segment-index-lifecycle:openAndCompact` | `315.309 ms/op` | `268.180 ms/op` | `-14.95%` | `worse` |
| `segment-index-lifecycle:openExisting` | `297.089 ms/op` | `250.519 ms/op` | `-15.68%` | `worse` |
| `segment-index-mixed-drain:partitionedIngestMixed` | `568774.546 ops/s` | `563579.651 ops/s` | `-0.91%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:getWorkload` | `277521.104 ops/s` | `277280.613 ops/s` | `-0.09%` | `neutral` |
| `segment-index-mixed-drain:partitionedIngestMixed:putWorkload` | `291253.442 ops/s` | `286299.038 ops/s` | `-1.70%` | `neutral` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed` | `1040103.239 ops/s` | `1162172.065 ops/s` | `+11.74%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:getWorkload` | `1003096.054 ops/s` | `1126855.092 ops/s` | `+12.34%` | `better` |
| `segment-index-mixed-split-heavy:partitionedIngestMixed:putWorkload` | `37007.185 ops/s` | `35316.973 ops/s` | `-4.57%` | `warning` |
| `segment-index-persisted-mutation-concurrent:deleteSync` | `9808.859 ops/s` | `7576.685 ops/s` | `-22.76%` | `worse` |
| `segment-index-persisted-mutation-concurrent:putSync` | `9482.244 ops/s` | `7682.731 ops/s` | `-18.98%` | `worse` |
| `segment-index-persisted-mutation:deleteSync` | `4550.849 ops/s` | `3560.043 ops/s` | `-21.77%` | `worse` |
| `segment-index-persisted-mutation:putSync` | `4332.714 ops/s` | `3421.947 ops/s` | `-21.02%` | `worse` |
| `segment-index-range-scan:boundedScan` | `28.917 us/op` | `29.866 us/op` | `+3.28%` | `better` |
| `segment-index-range-scan:fullStreamRangeFallback` | `2136.474 us/op` | `2023.778 us/op` | `-5.27%` | `warning` |
| `segment-index-range-scan:sequentialRead` | `4036.043 us/op` | `3870.907 us/op` | `-4.09%` | `warning` |
| `segment-merge-sequential:mergeSequential` | `360.715 us/op` | `336.612 us/op` | `-6.68%` | `warning` |
