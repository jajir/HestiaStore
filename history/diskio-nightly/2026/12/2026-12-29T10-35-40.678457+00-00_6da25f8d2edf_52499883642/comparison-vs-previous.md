# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `99.577 ms/op` | `94.361 ms/op` | `-5.24%` | `warning` |
| `diskio-sequential-read-32k:readSequentialFile` | `62.390 ms/op` | `78.471 ms/op` | `+25.77%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `68.770 ms/op` | `76.681 ms/op` | `+11.50%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `43.485 ms/op` | `48.632 ms/op` | `+11.84%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `27.215 ms/op` | `41.285 ms/op` | `+51.70%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `33.390 ms/op` | `45.976 ms/op` | `+37.69%` | `better` |
