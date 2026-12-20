# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `66.230 ms/op` | `76.859 ms/op` | `+16.05%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `56.667 ms/op` | `50.263 ms/op` | `-11.30%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `57.966 ms/op` | `54.971 ms/op` | `-5.17%` | `warning` |
| `diskio-sequential-write-1k:writeSequentialFile` | `30.694 ms/op` | `39.382 ms/op` | `+28.31%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `37.100 ms/op` | `37.698 ms/op` | `+1.61%` | `neutral` |
| `diskio-sequential-write-4k:writeSequentialFile` | `35.084 ms/op` | `54.774 ms/op` | `+56.12%` | `better` |
