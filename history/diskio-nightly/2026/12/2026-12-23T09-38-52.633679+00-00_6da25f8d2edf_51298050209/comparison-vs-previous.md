# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `66.763 ms/op` | `82.970 ms/op` | `+24.27%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `45.607 ms/op` | `57.013 ms/op` | `+25.01%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `50.282 ms/op` | `62.414 ms/op` | `+24.13%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `36.294 ms/op` | `39.664 ms/op` | `+9.28%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `34.792 ms/op` | `26.892 ms/op` | `-22.71%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `32.749 ms/op` | `31.555 ms/op` | `-3.65%` | `warning` |
