# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `76.927 ms/op` | `67.542 ms/op` | `-12.20%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `51.165 ms/op` | `54.788 ms/op` | `+7.08%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `55.168 ms/op` | `56.747 ms/op` | `+2.86%` | `neutral` |
| `diskio-sequential-write-1k:writeSequentialFile` | `36.627 ms/op` | `31.068 ms/op` | `-15.18%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `55.947 ms/op` | `42.470 ms/op` | `-24.09%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `35.450 ms/op` | `33.815 ms/op` | `-4.61%` | `warning` |
