# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `66.733 ms/op` | `82.220 ms/op` | `+23.21%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `43.450 ms/op` | `70.628 ms/op` | `+62.55%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `49.286 ms/op` | `73.485 ms/op` | `+49.10%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `34.821 ms/op` | `40.647 ms/op` | `+16.73%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `31.305 ms/op` | `35.895 ms/op` | `+14.66%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `31.213 ms/op` | `38.040 ms/op` | `+21.87%` | `better` |
