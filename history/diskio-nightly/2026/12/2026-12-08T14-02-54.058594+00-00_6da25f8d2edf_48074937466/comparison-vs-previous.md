# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `82.220 ms/op` | `79.322 ms/op` | `-3.52%` | `warning` |
| `diskio-sequential-read-32k:readSequentialFile` | `70.628 ms/op` | `48.565 ms/op` | `-31.24%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `73.485 ms/op` | `55.521 ms/op` | `-24.45%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `40.647 ms/op` | `40.383 ms/op` | `-0.65%` | `neutral` |
| `diskio-sequential-write-32k:writeSequentialFile` | `35.895 ms/op` | `45.503 ms/op` | `+26.77%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `38.040 ms/op` | `33.292 ms/op` | `-12.48%` | `worse` |
