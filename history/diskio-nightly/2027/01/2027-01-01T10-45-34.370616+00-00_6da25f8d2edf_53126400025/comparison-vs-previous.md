# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `64.755 ms/op` | `77.784 ms/op` | `+20.12%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `54.517 ms/op` | `50.193 ms/op` | `-7.93%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `60.034 ms/op` | `56.898 ms/op` | `-5.22%` | `warning` |
| `diskio-sequential-write-1k:writeSequentialFile` | `30.821 ms/op` | `36.627 ms/op` | `+18.84%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `45.196 ms/op` | `35.498 ms/op` | `-21.46%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `33.726 ms/op` | `34.144 ms/op` | `+1.24%` | `neutral` |
