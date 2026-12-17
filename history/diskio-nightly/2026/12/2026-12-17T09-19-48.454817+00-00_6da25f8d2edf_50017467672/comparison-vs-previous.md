# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `82.806 ms/op` | `77.186 ms/op` | `-6.79%` | `warning` |
| `diskio-sequential-read-32k:readSequentialFile` | `57.207 ms/op` | `51.724 ms/op` | `-9.58%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `64.283 ms/op` | `54.680 ms/op` | `-14.94%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `39.862 ms/op` | `36.434 ms/op` | `-8.60%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `27.198 ms/op` | `41.931 ms/op` | `+54.17%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `32.244 ms/op` | `38.011 ms/op` | `+17.89%` | `better` |
