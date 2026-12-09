# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `79.322 ms/op` | `100.887 ms/op` | `+27.19%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `48.565 ms/op` | `61.587 ms/op` | `+26.81%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `55.521 ms/op` | `68.452 ms/op` | `+23.29%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `40.383 ms/op` | `43.173 ms/op` | `+6.91%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `45.503 ms/op` | `27.307 ms/op` | `-39.99%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `33.292 ms/op` | `33.476 ms/op` | `+0.55%` | `neutral` |
