# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `67.028 ms/op` | `66.733 ms/op` | `-0.44%` | `neutral` |
| `diskio-sequential-read-32k:readSequentialFile` | `56.713 ms/op` | `43.450 ms/op` | `-23.39%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `60.574 ms/op` | `49.286 ms/op` | `-18.63%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `31.268 ms/op` | `34.821 ms/op` | `+11.36%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `40.562 ms/op` | `31.305 ms/op` | `-22.82%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `33.933 ms/op` | `31.213 ms/op` | `-8.01%` | `worse` |
