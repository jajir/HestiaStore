# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `70.144 ms/op` | `66.230 ms/op` | `-5.58%` | `warning` |
| `diskio-sequential-read-32k:readSequentialFile` | `42.735 ms/op` | `56.667 ms/op` | `+32.60%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `52.246 ms/op` | `57.966 ms/op` | `+10.95%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `37.035 ms/op` | `30.694 ms/op` | `-17.12%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `33.967 ms/op` | `37.100 ms/op` | `+9.22%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `32.631 ms/op` | `35.084 ms/op` | `+7.52%` | `better` |
