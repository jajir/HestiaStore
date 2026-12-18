# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `77.186 ms/op` | `70.144 ms/op` | `-9.12%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `51.724 ms/op` | `42.735 ms/op` | `-17.38%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `54.680 ms/op` | `52.246 ms/op` | `-4.45%` | `warning` |
| `diskio-sequential-write-1k:writeSequentialFile` | `36.434 ms/op` | `37.035 ms/op` | `+1.65%` | `neutral` |
| `diskio-sequential-write-32k:writeSequentialFile` | `41.931 ms/op` | `33.967 ms/op` | `-18.99%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `38.011 ms/op` | `32.631 ms/op` | `-14.15%` | `worse` |
