# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `76.859 ms/op` | `66.763 ms/op` | `-13.14%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `50.263 ms/op` | `45.607 ms/op` | `-9.26%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `54.971 ms/op` | `50.282 ms/op` | `-8.53%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `39.382 ms/op` | `36.294 ms/op` | `-7.84%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `37.698 ms/op` | `34.792 ms/op` | `-7.71%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `54.774 ms/op` | `32.749 ms/op` | `-40.21%` | `worse` |
