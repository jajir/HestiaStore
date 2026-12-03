# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `79.120 ms/op` | `61.248 ms/op` | `-22.59%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `50.241 ms/op` | `51.712 ms/op` | `+2.93%` | `neutral` |
| `diskio-sequential-read-4k:readSequentialFile` | `54.950 ms/op` | `56.220 ms/op` | `+2.31%` | `neutral` |
| `diskio-sequential-write-1k:writeSequentialFile` | `37.702 ms/op` | `32.524 ms/op` | `-13.73%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `51.859 ms/op` | `33.210 ms/op` | `-35.96%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `38.227 ms/op` | `32.458 ms/op` | `-15.09%` | `worse` |
