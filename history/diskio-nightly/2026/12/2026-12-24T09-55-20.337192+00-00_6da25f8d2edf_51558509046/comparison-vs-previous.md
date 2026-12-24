# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `82.970 ms/op` | `79.544 ms/op` | `-4.13%` | `warning` |
| `diskio-sequential-read-32k:readSequentialFile` | `57.013 ms/op` | `51.588 ms/op` | `-9.51%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `62.414 ms/op` | `55.087 ms/op` | `-11.74%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `39.664 ms/op` | `37.352 ms/op` | `-5.83%` | `warning` |
| `diskio-sequential-write-32k:writeSequentialFile` | `26.892 ms/op` | `40.370 ms/op` | `+50.12%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `31.555 ms/op` | `32.604 ms/op` | `+3.32%` | `better` |
