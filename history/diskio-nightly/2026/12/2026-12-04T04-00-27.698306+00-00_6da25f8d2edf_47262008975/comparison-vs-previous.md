# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `61.248 ms/op` | `87.260 ms/op` | `+42.47%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `51.712 ms/op` | `72.929 ms/op` | `+41.03%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `56.220 ms/op` | `77.613 ms/op` | `+38.05%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `32.524 ms/op` | `51.836 ms/op` | `+59.38%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `33.210 ms/op` | `52.533 ms/op` | `+58.19%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `32.458 ms/op` | `43.892 ms/op` | `+35.23%` | `better` |
