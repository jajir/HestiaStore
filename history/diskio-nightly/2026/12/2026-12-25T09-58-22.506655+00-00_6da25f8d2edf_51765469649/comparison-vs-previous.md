# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `79.544 ms/op` | `67.390 ms/op` | `-15.28%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `51.588 ms/op` | `61.152 ms/op` | `+18.54%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `55.087 ms/op` | `57.149 ms/op` | `+3.74%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `37.352 ms/op` | `30.553 ms/op` | `-18.20%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `40.370 ms/op` | `36.789 ms/op` | `-8.87%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `32.604 ms/op` | `35.146 ms/op` | `+7.80%` | `better` |
