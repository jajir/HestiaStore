# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `81.855 ms/op` | `82.896 ms/op` | `+1.27%` | `neutral` |
| `diskio-sequential-read-32k:readSequentialFile` | `54.796 ms/op` | `55.653 ms/op` | `+1.56%` | `neutral` |
| `diskio-sequential-read-4k:readSequentialFile` | `62.908 ms/op` | `61.521 ms/op` | `-2.20%` | `neutral` |
| `diskio-sequential-write-1k:writeSequentialFile` | `40.865 ms/op` | `39.728 ms/op` | `-2.78%` | `neutral` |
| `diskio-sequential-write-32k:writeSequentialFile` | `26.812 ms/op` | `26.827 ms/op` | `+0.06%` | `neutral` |
| `diskio-sequential-write-4k:writeSequentialFile` | `31.420 ms/op` | `31.116 ms/op` | `-0.97%` | `neutral` |
