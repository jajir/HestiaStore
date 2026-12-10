# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `100.887 ms/op` | `76.927 ms/op` | `-23.75%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `61.587 ms/op` | `51.165 ms/op` | `-16.92%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `68.452 ms/op` | `55.168 ms/op` | `-19.41%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `43.173 ms/op` | `36.627 ms/op` | `-15.16%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `27.307 ms/op` | `55.947 ms/op` | `+104.88%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `33.476 ms/op` | `35.450 ms/op` | `+5.89%` | `better` |
